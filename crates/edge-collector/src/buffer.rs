//! Embedded SQLite (WAL mode) Store-and-Forward Buffer (ADR-0003).
//!
//! Persists outbound Samples durably on local disk before HTTP upload, replays them
//! in strict oldest-first FIFO order, deletes rows only after explicit 2xx server ACK,
//! and enforces a configurable maximum disk quota via oldest-first eviction.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rusqlite::{params, Connection};
use shared::{Sample, Tag};
use thiserror::Error;
use tracing::warn;

#[derive(Debug, Error)]
pub enum BufferError {
    #[error("failed to prepare Store-and-Forward Buffer directory: {0}")]
    Io(#[from] std::io::Error),
    #[error("SQLite Store-and-Forward Buffer error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("Sample serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("Store-and-Forward Buffer lock poisoned")]
    LockPoisoned,
}

/// A durably buffered Sample paired with its monotonic FIFO sequence number.
#[derive(Debug, Clone)]
pub struct BufferedSample {
    pub seq: i64,
    pub sample: Sample,
}

/// Outcome of persisting a batch of Samples into the Store-and-Forward Buffer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EnqueueOutcome {
    pub enqueued: usize,
    pub evicted: u64,
}

/// Point-in-time operational telemetry for the Store-and-Forward Buffer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BufferStats {
    pub backlog_count: u64,
    pub logical_bytes: u64,
    pub disk_bytes: u64,
}

/// Durable local SQLite (WAL mode) Store-and-Forward Buffer.
pub struct StoreAndForwardBuffer {
    path: PathBuf,
    max_disk_bytes: u64,
    conn: Mutex<Connection>,
}

impl StoreAndForwardBuffer {
    /// Open or create a WAL-mode SQLite Store-and-Forward Buffer at `path`.
    pub fn open(path: impl AsRef<Path>, max_disk_bytes: u64) -> Result<Self, BufferError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }

        let conn = Connection::open(&path)?;
        conn.execute_batch(
            r#"
            PRAGMA auto_vacuum = INCREMENTAL;
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS buffered_samples (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                tag_id TEXT NOT NULL,
                timestamp_ns INTEGER NOT NULL,
                payload_json TEXT NOT NULL,
                payload_bytes INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cached_tags (
                tag_id TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL
            );
            "#,
        )?;

        Ok(Self {
            path,
            max_disk_bytes,
            conn: Mutex::new(conn),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn max_disk_bytes(&self) -> u64 {
        self.max_disk_bytes
    }

    /// Return the active SQLite journal mode (expected `"wal"`).
    pub fn journal_mode(&self) -> Result<String, BufferError> {
        let conn = self.conn.lock().map_err(|_| BufferError::LockPoisoned)?;
        let mode: String = conn.query_row("PRAGMA journal_mode;", [], |row| row.get(0))?;
        Ok(mode)
    }

    /// Durably persist `samples` into the Store-and-Forward Buffer.
    ///
    /// If the buffer exceeds `max_disk_bytes`, evicts the oldest buffered Samples first
    /// and emits an explicit warning log.
    pub fn enqueue(&self, samples: &[Sample]) -> Result<EnqueueOutcome, BufferError> {
        if samples.is_empty() {
            return Ok(EnqueueOutcome::default());
        }

        let mut conn = self.conn.lock().map_err(|_| BufferError::LockPoisoned)?;
        let tx = conn.transaction()?;

        {
            let mut stmt = tx.prepare_cached(
                r#"
                INSERT INTO buffered_samples (tag_id, timestamp_ns, payload_json, payload_bytes)
                VALUES (?1, ?2, ?3, ?4)
                "#,
            )?;
            for sample in samples {
                let payload_json = serde_json::to_string(sample)?;
                let payload_bytes = payload_json.len() as i64;
                let ts_ns = sample.timestamp.timestamp_nanos_opt().unwrap_or(0);
                stmt.execute(params![sample.tag_id, ts_ns, payload_json, payload_bytes])?;
            }
        }

        let mut evicted = 0u64;
        if self.max_disk_bytes > 0 {
            let mut total_bytes: u64 = tx.query_row(
                "SELECT COALESCE(SUM(payload_bytes), 0) FROM buffered_samples",
                [],
                |row| row.get::<_, i64>(0).map(|v| v.max(0) as u64),
            )?;

            if total_bytes > self.max_disk_bytes {
                let mut cutoff_seq: Option<i64> = None;
                {
                    let mut scan = tx.prepare_cached(
                        "SELECT seq, payload_bytes FROM buffered_samples ORDER BY seq ASC",
                    )?;
                    let mut rows = scan.query([])?;
                    while total_bytes > self.max_disk_bytes {
                        let Some(row) = rows.next()? else {
                            break;
                        };
                        let seq: i64 = row.get(0)?;
                        let bytes: i64 = row.get(1)?;
                        total_bytes = total_bytes.saturating_sub(bytes.max(0) as u64);
                        cutoff_seq = Some(seq);
                        evicted += 1;
                    }
                }

                if let Some(max_evict_seq) = cutoff_seq {
                    tx.execute(
                        "DELETE FROM buffered_samples WHERE seq <= ?1",
                        params![max_evict_seq],
                    )?;
                }
            }
        }

        let remaining_backlog: u64 = if evicted > 0 {
            tx.query_row("SELECT COUNT(*) FROM buffered_samples", [], |row| {
                row.get::<_, i64>(0).map(|v| v.max(0) as u64)
            })?
        } else {
            0
        };

        tx.commit()?;

        if evicted > 0 {
            let _ = conn.execute_batch("PRAGMA incremental_vacuum;");
            warn!(
                buffer_path = %self.path.display(),
                evicted_samples = evicted,
                max_disk_bytes = self.max_disk_bytes,
                remaining_backlog,
                "Store-and-Forward Buffer exceeded disk quota; evicted oldest buffered Samples"
            );
        }

        Ok(EnqueueOutcome {
            enqueued: samples.len(),
            evicted,
        })
    }

    /// Peek up to `limit` oldest buffered Samples without deleting them.
    pub fn peek_oldest(&self, limit: usize) -> Result<Vec<BufferedSample>, BufferError> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let conn = self.conn.lock().map_err(|_| BufferError::LockPoisoned)?;
        let mut stmt = conn.prepare_cached(
            r#"
            SELECT seq, payload_json
            FROM buffered_samples
            ORDER BY seq ASC
            LIMIT ?1
            "#,
        )?;
        let rows = stmt.query_map(params![limit as i64], |row| {
            let seq: i64 = row.get(0)?;
            let payload_json: String = row.get(1)?;
            Ok((seq, payload_json))
        })?;

        let mut out = Vec::new();
        for row in rows {
            let (seq, payload_json) = row?;
            let sample: Sample = serde_json::from_str(&payload_json)?;
            out.push(BufferedSample { seq, sample });
        }
        Ok(out)
    }

    /// Delete all buffered Samples up to and including `max_seq` after explicit 2xx server ACK.
    pub fn ack_through(&self, max_seq: i64) -> Result<usize, BufferError> {
        let conn = self.conn.lock().map_err(|_| BufferError::LockPoisoned)?;
        let deleted = conn.execute(
            "DELETE FROM buffered_samples WHERE seq <= ?1",
            params![max_seq],
        )?;
        Ok(deleted)
    }

    /// Return current Backlog count, logical payload bytes, and on-disk SQLite footprint.
    pub fn stats(&self) -> Result<BufferStats, BufferError> {
        let conn = self.conn.lock().map_err(|_| BufferError::LockPoisoned)?;
        let (backlog_count, logical_bytes): (i64, i64) = conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(payload_bytes), 0) FROM buffered_samples",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        drop(conn);

        let disk_bytes = sqlite_disk_footprint(&self.path);
        Ok(BufferStats {
            backlog_count: backlog_count.max(0) as u64,
            logical_bytes: logical_bytes.max(0) as u64,
            disk_bytes,
        })
    }

    /// Persist the latest fetched Tag configuration snapshot into local SQLite so the
    /// Edge Collector can start collecting immediately even if the Historian Server is
    /// unreachable on a subsequent restart.
    pub fn save_cached_tags(&self, tags: &[Tag]) -> Result<(), BufferError> {
        let mut conn = self.conn.lock().map_err(|_| BufferError::LockPoisoned)?;
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM cached_tags", [])?;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO cached_tags (tag_id, payload_json) VALUES (?1, ?2)",
            )?;
            for tag in tags {
                let payload_json = serde_json::to_string(tag)?;
                stmt.execute(params![tag.id, payload_json])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Load the last cached Tag configuration snapshot from local SQLite.
    pub fn load_cached_tags(&self) -> Result<Vec<Tag>, BufferError> {
        let conn = self.conn.lock().map_err(|_| BufferError::LockPoisoned)?;
        let mut stmt =
            conn.prepare_cached("SELECT payload_json FROM cached_tags ORDER BY tag_id ASC")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;

        let mut tags = Vec::new();
        for row in rows {
            let payload_json = row?;
            let tag: Tag = serde_json::from_str(&payload_json)?;
            tags.push(tag);
        }
        Ok(tags)
    }
}

fn sqlite_disk_footprint(db_path: &Path) -> u64 {
    let mut total = file_len(db_path);
    let mut wal = db_path.as_os_str().to_os_string();
    wal.push("-wal");
    total += file_len(Path::new(&wal));

    let mut shm = db_path.as_os_str().to_os_string();
    shm.push("-shm");
    total += file_len(Path::new(&shm));
    total
}

fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

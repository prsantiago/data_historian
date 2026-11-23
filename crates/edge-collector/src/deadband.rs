//! Per-Tag Deadband and Heartbeat Interval filtering for an Edge Collector.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use shared::{QualityCode, Sample, SampleValue, Tag, TagId};

/// Numeric change threshold mode for a Tag's Deadband in Engineering Units.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DeadbandMode {
    /// Suppress when `|new - last| <= threshold`; forward only when `|new - last| > threshold`.
    /// Values `<= 0.0` disable numeric Deadband.
    Absolute(f64),
}

/// Per-Tag Deadband and Heartbeat Interval configuration.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TagFilterConfig {
    pub mode: DeadbandMode,
    pub heartbeat_interval_ms: u64,
}

impl Default for TagFilterConfig {
    fn default() -> Self {
        Self {
            mode: DeadbandMode::Absolute(0.0),
            heartbeat_interval_ms: 0,
        }
    }
}

impl From<&Tag> for TagFilterConfig {
    fn from(tag: &Tag) -> Self {
        Self {
            mode: DeadbandMode::Absolute(tag.deadband),
            heartbeat_interval_ms: tag.heartbeat_interval_ms,
        }
    }
}

#[derive(Debug, Clone)]
struct LastForwarded {
    timestamp: DateTime<Utc>,
    value: SampleValue,
    quality_code: QualityCode,
    raw_status_code: Option<u32>,
}

/// Stateful per-Tag Deadband and Heartbeat Interval filter.
#[derive(Debug, Default)]
pub struct DeadbandFilter {
    configs: HashMap<TagId, TagFilterConfig>,
    last_forwarded: HashMap<TagId, LastForwarded>,
}

impl DeadbandFilter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set or update the filter configuration for a single Tag without discarding its baseline state.
    pub fn set_tag_config(&mut self, tag_id: impl Into<TagId>, config: TagFilterConfig) {
        self.configs.insert(tag_id.into(), config);
    }

    /// Reload Tag configurations from a full Tag snapshot fetched from the Historian Server.
    ///
    /// Preserves last-forwarded baseline state for Tags that remain present and removes state for
    /// Tags that are no longer assigned.
    pub fn update_from_tags(&mut self, tags: &[Tag]) {
        let mut active_ids: HashSet<&str> = HashSet::with_capacity(tags.len());
        for tag in tags {
            active_ids.insert(tag.id.as_str());
            self.configs
                .insert(tag.id.clone(), TagFilterConfig::from(tag));
        }

        self.configs.retain(|id, _| active_ids.contains(id.as_str()));
        self.last_forwarded
            .retain(|id, _| active_ids.contains(id.as_str()));
    }

    /// Evaluate whether `sample` should be forwarded or suppressed by Deadband.
    ///
    /// Forwarding rules:
    /// 1. First Sample for a Tag always forwards.
    /// 2. Any Quality Code transition (`Good` <-> `Uncertain` <-> `Bad`) always forwards immediately.
    /// 3. If Heartbeat Interval (`heartbeat_interval_ms > 0`) has elapsed since the last forwarded
    ///    Sample, always forwards.
    /// 4. Non-numeric (`Boolean`, `String`) Samples forward immediately on value change and
    ///    suppress identical values until Heartbeat Interval.
    /// 5. Numeric (`Float`, `Integer`) Samples forward when `|value - last_forwarded| > deadband`
    ///    (or when Deadband is `<= 0.0`).
    pub fn should_forward(&mut self, sample: &Sample) -> bool {
        let config = self
            .configs
            .get(&sample.tag_id)
            .copied()
            .unwrap_or_default();

        let forward = match self.last_forwarded.get(&sample.tag_id) {
            None => true,
            Some(last) => {
                if sample.quality_code != last.quality_code {
                    true
                } else if config.heartbeat_interval_ms > 0
                    && (sample.timestamp - last.timestamp)
                        >= Duration::milliseconds(config.heartbeat_interval_ms as i64)
                {
                    true
                } else {
                    value_exceeds_deadband(&last.value, &sample.value, config.mode)
                }
            }
        };

        if forward {
            self.last_forwarded.insert(
                sample.tag_id.clone(),
                LastForwarded {
                    timestamp: sample.timestamp,
                    value: sample.value.clone(),
                    quality_code: sample.quality_code,
                    raw_status_code: sample.raw_status_code,
                },
            );
        }

        forward
    }

    /// Re-emit the last baseline Sample at timestamp `now` for any Tag whose configured
    /// Heartbeat Interval has elapsed (`now - last_forwarded.timestamp >= heartbeat_interval`)
    /// without receiving a new forwarded Sample.
    pub fn due_heartbeats(&mut self, now: DateTime<Utc>) -> Vec<Sample> {
        let mut emitted = Vec::new();

        for (tag_id, last) in &mut self.last_forwarded {
            let config = self.configs.get(tag_id).copied().unwrap_or_default();
            if config.heartbeat_interval_ms == 0 {
                continue;
            }
            let interval = Duration::milliseconds(config.heartbeat_interval_ms as i64);
            if (now - last.timestamp) >= interval {
                last.timestamp = now;
                emitted.push(Sample {
                    tag_id: tag_id.clone(),
                    timestamp: now,
                    value: last.value.clone(),
                    quality_code: last.quality_code,
                    raw_status_code: last.raw_status_code,
                });
            }
        }

        emitted.sort_by(|a, b| a.tag_id.cmp(&b.tag_id));
        emitted
    }
}

fn value_exceeds_deadband(last: &SampleValue, current: &SampleValue, mode: DeadbandMode) -> bool {
    match (last, current) {
        (SampleValue::Float(a), SampleValue::Float(b)) => numeric_exceeds_deadband(*a, *b, mode),
        (SampleValue::Integer(a), SampleValue::Integer(b)) => {
            numeric_exceeds_deadband(*a as f64, *b as f64, mode)
        }
        (SampleValue::Float(a), SampleValue::Integer(b)) => {
            numeric_exceeds_deadband(*a, *b as f64, mode)
        }
        (SampleValue::Integer(a), SampleValue::Float(b)) => {
            numeric_exceeds_deadband(*a as f64, *b, mode)
        }
        // Non-numeric values (Boolean, String, or mismatched types) bypass Deadband on any change.
        _ => last != current,
    }
}

fn numeric_exceeds_deadband(last: f64, current: f64, mode: DeadbandMode) -> bool {
    if last.is_nan() || current.is_nan() {
        return !(last.is_nan() && current.is_nan());
    }

    match mode {
        DeadbandMode::Absolute(threshold) => {
            if threshold <= 0.0 {
                true
            } else {
                (current - last).abs() > threshold
            }
        }
    }
}

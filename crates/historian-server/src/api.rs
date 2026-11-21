use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use axum::{
    body::Body,
    extract::{ws::WebSocketUpgrade, FromRef, Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use shared::{
    Asset, AssetId, AssetTreeNode, AssetTreeResponse, CollectorHealth, CollectorHeartbeat,
    CollectorStatus, IngestBatchRequest, IngestBatchResponse, QualityCode, Sample, SampleValue,
    SeriesQueryResponse, Tag, TagId, TagSeries, TagWithLatest,
};
use tokio_stream::wrappers::ReceiverStream;
use tower_http::{
    cors::CorsLayer,
    decompression::RequestDecompressionLayer,
    services::{ServeDir, ServeFile},
    trace::TraceLayer,
};

use crate::storage::{MetadataStore, StorageError, TimeSeriesStore};
use crate::ws::{handle_ws_upgrade, LiveHub};

/// Default staleness window after which an Edge Collector with no heartbeat is marked `Offline`.
pub const DEFAULT_COLLECTOR_STALE_SECONDS: i64 = 15;

#[derive(Clone)]
pub struct AppState {
    pub ts_store: Arc<dyn TimeSeriesStore>,
    pub metadata_store: Arc<dyn MetadataStore>,
}

#[derive(Clone)]
struct RouterState {
    app: AppState,
    collector_stale_after: Duration,
    live_hub: LiveHub,
}

impl FromRef<RouterState> for AppState {
    fn from_ref(state: &RouterState) -> Self {
        state.app.clone()
    }
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

enum ApiError {
    BadRequest(String),
    NotFound(String),
    Storage(StorageError),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            ApiError::BadRequest(msg) => {
                (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: msg })).into_response()
            }
            ApiError::NotFound(msg) => {
                (StatusCode::NOT_FOUND, Json(ErrorResponse { error: msg })).into_response()
            }
            ApiError::Storage(err) => {
                let status = match &err {
                    StorageError::Conflict(_) => StatusCode::CONFLICT,
                    StorageError::NotFound(_) => StatusCode::NOT_FOUND,
                    StorageError::InvalidInput(_) => StatusCode::BAD_REQUEST,
                    StorageError::Backend(_) => StatusCode::INTERNAL_SERVER_ERROR,
                };
                (
                    status,
                    Json(ErrorResponse {
                        error: err.to_string(),
                    }),
                )
                    .into_response()
            }
        }
    }
}

impl From<StorageError> for ApiError {
    fn from(err: StorageError) -> Self {
        ApiError::Storage(err)
    }
}

#[derive(Debug, Deserialize)]
struct SeriesQueryParams {
    tag_ids: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    max_buckets: Option<usize>,
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

async fn ingest_samples(
    State(state): State<RouterState>,
    Json(payload): Json<IngestBatchRequest>,
) -> Result<Json<IngestBatchResponse>, ApiError> {
    let accepted = state.app.ts_store.ingest_samples(&payload.samples).await?;
    state.live_hub.publish_samples(payload.samples);
    Ok(Json(IngestBatchResponse { accepted }))
}

async fn ws_stream(ws: WebSocketUpgrade, State(state): State<RouterState>) -> Response {
    handle_ws_upgrade(ws, state.live_hub)
}

async fn query_series(
    State(state): State<AppState>,
    Query(params): Query<SeriesQueryParams>,
) -> Result<Json<SeriesQueryResponse>, ApiError> {
    let tag_ids: Vec<&str> = params
        .tag_ids
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();

    if tag_ids.is_empty() {
        return Err(ApiError::BadRequest(
            "tag_ids must contain at least one Tag ID".to_string(),
        ));
    }

    if params.start > params.end {
        return Err(ApiError::BadRequest(
            "start timestamp must be <= end timestamp".to_string(),
        ));
    }

    let mut series = Vec::with_capacity(tag_ids.len());
    for tag_id in tag_ids {
        let result = state
            .ts_store
            .query_series(tag_id, params.start, params.end, params.max_buckets)
            .await?;
        series.push(TagSeries {
            tag_id: tag_id.to_string(),
            samples: result.samples,
            downsampled: result.downsampled,
            summary: result.summary,
            quality_spans: result.quality_spans,
        });
    }

    Ok(Json(SeriesQueryResponse { series }))
}

fn validate_asset(asset: &Asset) -> Result<(), ApiError> {
    if asset.id.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "asset.id must not be empty".to_string(),
        ));
    }
    if asset.name.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "asset.name must not be empty".to_string(),
        ));
    }
    if asset.asset_path.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "asset.asset_path must not be empty".to_string(),
        ));
    }
    Ok(())
}

fn validate_tag(tag: &Tag) -> Result<(), ApiError> {
    if tag.id.trim().is_empty() {
        return Err(ApiError::BadRequest("tag.id must not be empty".to_string()));
    }
    if tag.name.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "tag.name must not be empty".to_string(),
        ));
    }
    if tag.asset_path.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "tag.asset_path must not be empty".to_string(),
        ));
    }
    Ok(())
}

async fn list_assets(State(state): State<AppState>) -> Result<Json<Vec<Asset>>, ApiError> {
    let assets = state.metadata_store.list_assets().await?;
    Ok(Json(assets))
}

async fn create_asset(
    State(state): State<AppState>,
    Json(asset): Json<Asset>,
) -> Result<(StatusCode, Json<Asset>), ApiError> {
    validate_asset(&asset)?;
    let created = state.metadata_store.create_asset(&asset).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_asset(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Asset>, ApiError> {
    let asset = state
        .metadata_store
        .get_asset(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("asset '{id}' not found")))?;
    Ok(Json(asset))
}

async fn update_asset(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(mut asset): Json<Asset>,
) -> Result<Json<Asset>, ApiError> {
    asset.id = id;
    validate_asset(&asset)?;
    let updated = state.metadata_store.update_asset(&asset).await?;
    Ok(Json(updated))
}

async fn delete_asset(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let deleted = state.metadata_store.delete_asset(&id).await?;
    if !deleted {
        return Err(ApiError::NotFound(format!("asset '{id}' not found")));
    }
    Ok(StatusCode::NO_CONTENT)
}

fn build_asset_node(
    asset: &Asset,
    children_by_parent: &HashMap<Option<AssetId>, Vec<Asset>>,
    tags_by_asset: &HashMap<AssetId, Vec<TagWithLatest>>,
) -> AssetTreeNode {
    let children = children_by_parent
        .get(&Some(asset.id.clone()))
        .map(|kids| {
            kids.iter()
                .map(|child| build_asset_node(child, children_by_parent, tags_by_asset))
                .collect()
        })
        .unwrap_or_default();

    let tags = tags_by_asset.get(&asset.id).cloned().unwrap_or_default();

    AssetTreeNode {
        asset: asset.clone(),
        children,
        tags,
    }
}

async fn get_asset_tree(
    State(state): State<AppState>,
) -> Result<Json<AssetTreeResponse>, ApiError> {
    let assets = state.metadata_store.list_assets().await?;
    let tags = state.metadata_store.list_tags().await?;

    let tag_ids: Vec<TagId> = tags.iter().map(|t| t.id.clone()).collect();
    let latest_map: HashMap<TagId, Sample> = state.ts_store.query_latest_samples(&tag_ids).await?;

    let asset_id_by_path: HashMap<&str, &str> = assets
        .iter()
        .map(|a| (a.asset_path.as_str(), a.id.as_str()))
        .collect();

    let mut children_by_parent: HashMap<Option<AssetId>, Vec<Asset>> = HashMap::new();
    for asset in &assets {
        children_by_parent
            .entry(asset.parent_id.clone())
            .or_default()
            .push(asset.clone());
    }

    let mut tags_by_asset: HashMap<AssetId, Vec<TagWithLatest>> = HashMap::new();
    let mut unassigned_tags: Vec<TagWithLatest> = Vec::new();

    for tag in tags {
        let latest_sample = latest_map.get(&tag.id).cloned();
        let resolved_asset_id = tag.asset_id.clone().or_else(|| {
            tag.asset_path
                .rsplit_once('/')
                .and_then(|(parent_path, _)| asset_id_by_path.get(parent_path).map(|s| (*s).to_string()))
        });

        let enriched = TagWithLatest { tag, latest_sample };
        if let Some(asset_id) = resolved_asset_id {
            tags_by_asset.entry(asset_id).or_default().push(enriched);
        } else {
            unassigned_tags.push(enriched);
        }
    }

    let roots = children_by_parent
        .get(&None)
        .map(|root_assets| {
            root_assets
                .iter()
                .map(|root| build_asset_node(root, &children_by_parent, &tags_by_asset))
                .collect()
        })
        .unwrap_or_default();

    Ok(Json(AssetTreeResponse {
        assets: roots,
        unassigned_tags,
    }))
}

async fn list_tags(State(state): State<AppState>) -> Result<Json<Vec<Tag>>, ApiError> {
    let tags = state.metadata_store.list_tags().await?;
    Ok(Json(tags))
}

async fn upsert_tag(
    State(state): State<AppState>,
    Json(tag): Json<Tag>,
) -> Result<Json<Tag>, ApiError> {
    validate_tag(&tag)?;
    let saved = state.metadata_store.upsert_tag(&tag).await?;
    Ok(Json(saved))
}

async fn get_tag(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<TagWithLatest>, ApiError> {
    let tag = state
        .metadata_store
        .get_tag(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("tag '{id}' not found")))?;
    let latest_map = state
        .ts_store
        .query_latest_samples(std::slice::from_ref(&tag.id))
        .await?;
    let latest_sample = latest_map.get(&tag.id).cloned();
    Ok(Json(TagWithLatest { tag, latest_sample }))
}

async fn update_tag(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(mut tag): Json<Tag>,
) -> Result<Json<Tag>, ApiError> {
    if state.metadata_store.get_tag(&id).await?.is_none() {
        return Err(ApiError::NotFound(format!("tag '{id}' not found")));
    }
    tag.id = id;
    validate_tag(&tag)?;
    let saved = state.metadata_store.upsert_tag(&tag).await?;
    Ok(Json(saved))
}

async fn delete_tag(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let deleted = state.metadata_store.delete_tag(&id).await?;
    if !deleted {
        return Err(ApiError::NotFound(format!("tag '{id}' not found")));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn post_collector_heartbeat(
    State(state): State<RouterState>,
    Json(heartbeat): Json<CollectorHeartbeat>,
) -> Result<Json<CollectorHealth>, ApiError> {
    if heartbeat.collector_id.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "collector_id must not be empty".to_string(),
        ));
    }

    let health = CollectorHealth {
        collector_id: heartbeat.collector_id.trim().to_string(),
        status: heartbeat.status,
        samples_per_sec: if heartbeat.samples_per_sec.is_finite() {
            heartbeat.samples_per_sec.max(0.0)
        } else {
            0.0
        },
        backlog_count: heartbeat.backlog_count,
        buffer_disk_bytes: heartbeat.buffer_disk_bytes,
        source_connected: heartbeat.source_connected,
        last_ack_at: heartbeat.last_ack_at,
        last_heartbeat_at: Utc::now(),
        evicted_samples: heartbeat.evicted_samples,
    };

    let saved = state
        .app
        .metadata_store
        .upsert_collector_health(&health)
        .await?;
    state.live_hub.publish_collector_health(saved.clone());

    if saved.status != CollectorStatus::Offline {
        if let Ok(wait) = state.collector_stale_after.to_std() {
            if !wait.is_zero() {
                let metadata_store = state.app.metadata_store.clone();
                let live_hub = state.live_hub.clone();
                let collector_id = saved.collector_id.clone();
                let heartbeat_ts = saved.last_heartbeat_at;
                tokio::spawn(async move {
                    tokio::time::sleep(wait).await;
                    if let Ok(collectors) = metadata_store.list_collector_health().await {
                        if let Some(mut current) = collectors
                            .into_iter()
                            .find(|c| c.collector_id == collector_id)
                        {
                            if current.last_heartbeat_at == heartbeat_ts
                                && current.status != CollectorStatus::Offline
                            {
                                current.status = CollectorStatus::Offline;
                                current.samples_per_sec = 0.0;
                                live_hub.publish_collector_health(current);
                            }
                        }
                    }
                });
            }
        }
    }

    Ok(Json(saved))
}

async fn list_collectors(
    State(state): State<RouterState>,
) -> Result<Json<Vec<CollectorHealth>>, ApiError> {
    let now = Utc::now();
    let mut collectors = state.app.metadata_store.list_collector_health().await?;
    for collector in &mut collectors {
        if now.signed_duration_since(collector.last_heartbeat_at) > state.collector_stale_after {
            collector.status = CollectorStatus::Offline;
            collector.samples_per_sec = 0.0;
        }
    }
    Ok(Json(collectors))
}

#[derive(Debug, Deserialize)]
struct CsvExportParams {
    tag_ids: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

fn csv_escape(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

fn format_sample_value_csv(value: &SampleValue) -> String {
    match value {
        SampleValue::Float(v) => v.to_string(),
        SampleValue::Integer(v) => v.to_string(),
        SampleValue::Boolean(v) => {
            if *v {
                "true".to_string()
            } else {
                "false".to_string()
            }
        }
        SampleValue::String(s) => csv_escape(s),
    }
}

fn format_quality_code_csv(quality: QualityCode) -> &'static str {
    match quality {
        QualityCode::Good => "Good",
        QualityCode::Uncertain => "Uncertain",
        QualityCode::Bad => "Bad",
    }
}

async fn export_csv(
    State(state): State<AppState>,
    Query(params): Query<CsvExportParams>,
) -> Result<Response, ApiError> {
    let tag_ids: Vec<String> = params
        .tag_ids
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect();

    if tag_ids.is_empty() {
        return Err(ApiError::BadRequest(
            "tag_ids must contain at least one Tag ID".to_string(),
        ));
    }

    if params.start > params.end {
        return Err(ApiError::BadRequest(
            "start timestamp must be <= end timestamp".to_string(),
        ));
    }

    // Resolve Asset Path and Engineering Unit metadata per Tag up front.
    let mut tag_meta: HashMap<String, (String, String)> = HashMap::with_capacity(tag_ids.len());
    for tag_id in &tag_ids {
        let meta = match state.metadata_store.get_tag(tag_id).await? {
            Some(tag) => (tag.asset_path, tag.engineering_unit),
            None => (tag_id.clone(), String::new()),
        };
        tag_meta.insert(tag_id.clone(), meta);
    }

    // Query raw Samples for each requested Tag and merge chronologically.
    let mut all_rows: Vec<(Sample, String, String)> = Vec::new();
    for tag_id in &tag_ids {
        let samples = state
            .ts_store
            .query_raw_samples(tag_id, params.start, params.end)
            .await?;
        let (asset_path, engineering_unit) = tag_meta
            .get(tag_id)
            .cloned()
            .unwrap_or_else(|| (tag_id.clone(), String::new()));
        for sample in samples {
            all_rows.push((sample, asset_path.clone(), engineering_unit.clone()));
        }
    }

    all_rows.sort_by(|a, b| {
        a.0.timestamp
            .cmp(&b.0.timestamp)
            .then_with(|| a.1.cmp(&b.1))
    });

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(16);
    tokio::spawn(async move {
        if tx
            .send(Ok(
                "timestamp,asset_path,value,engineering_unit,quality_code\n".to_string(),
            ))
            .await
            .is_err()
        {
            return;
        }

        const CHUNK_ROWS: usize = 256;
        for chunk in all_rows.chunks(CHUNK_ROWS) {
            let mut buf = String::with_capacity(chunk.len() * 64);
            for (sample, asset_path, engineering_unit) in chunk {
                let ts = sample
                    .timestamp
                    .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
                let path = csv_escape(asset_path);
                let val = format_sample_value_csv(&sample.value);
                let unit = csv_escape(engineering_unit);
                let qual = format_quality_code_csv(sample.quality_code);
                buf.push_str(&format!("{ts},{path},{val},{unit},{qual}\n"));
            }
            if tx.send(Ok(buf)).await.is_err() {
                return;
            }
        }
    });

    let filename = format!(
        "historian-export-{}-{}.csv",
        params.start.format("%Y%m%dT%H%M%SZ"),
        params.end.format("%Y%m%dT%H%M%SZ")
    );

    let body = Body::from_stream(ReceiverStream::new(rx));
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/csv; charset=utf-8")
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{filename}\""),
        )
        .body(body)
        .map_err(|e| ApiError::Storage(StorageError::Backend(e.to_string())))?;

    Ok(response)
}

pub fn build_router(state: AppState, web_dist_dir: Option<PathBuf>) -> Router {
    build_router_with_collector_timeout(
        state,
        web_dist_dir,
        Duration::seconds(DEFAULT_COLLECTOR_STALE_SECONDS),
    )
}

pub fn build_router_with_collector_timeout(
    state: AppState,
    web_dist_dir: Option<PathBuf>,
    collector_stale_after: Duration,
) -> Router {
    let router_state = RouterState {
        app: state,
        collector_stale_after,
        live_hub: LiveHub::new(),
    };

    let api_router = Router::new()
        .route("/api/v1/health", get(health))
        .route("/api/v1/ws", get(ws_stream))
        .route("/api/v1/ingest", post(ingest_samples))
        .route("/api/v1/query/series", get(query_series))
        .route("/api/v1/export/csv", get(export_csv))
        .route("/api/v1/assets", get(list_assets).post(create_asset))
        .route("/api/v1/assets/tree", get(get_asset_tree))
        .route(
            "/api/v1/assets/{id}",
            get(get_asset).put(update_asset).delete(delete_asset),
        )
        .route("/api/v1/tags", get(list_tags).post(upsert_tag))
        .route(
            "/api/v1/tags/{id}",
            get(get_tag).put(update_tag).delete(delete_tag),
        )
        .route("/api/v1/collectors", get(list_collectors))
        .route(
            "/api/v1/collectors/heartbeat",
            post(post_collector_heartbeat),
        )
        .with_state(router_state);

    let router = match web_dist_dir {
        Some(dir) if dir.is_dir() => {
            let index_file = dir.join("index.html");
            let static_service = ServeDir::new(&dir).fallback(ServeFile::new(index_file));
            api_router.fallback_service(static_service)
        }
        _ => api_router,
    };

    router
        .layer(RequestDecompressionLayer::new())
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
}

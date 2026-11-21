use std::path::PathBuf;
use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use shared::{IngestBatchRequest, IngestBatchResponse, SeriesQueryResponse, Tag, TagSeries};
use tower_http::{
    cors::CorsLayer,
    decompression::RequestDecompressionLayer,
    services::{ServeDir, ServeFile},
    trace::TraceLayer,
};

use crate::storage::{MetadataStore, StorageError, TimeSeriesStore};

#[derive(Clone)]
pub struct AppState {
    pub ts_store: Arc<dyn TimeSeriesStore>,
    pub metadata_store: Arc<dyn MetadataStore>,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

enum ApiError {
    BadRequest(String),
    Storage(StorageError),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            ApiError::BadRequest(msg) => {
                (StatusCode::BAD_REQUEST, Json(ErrorResponse { error: msg })).into_response()
            }
            ApiError::Storage(err) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: err.to_string(),
                }),
            )
                .into_response(),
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
    #[allow(dead_code)]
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
    State(state): State<AppState>,
    Json(payload): Json<IngestBatchRequest>,
) -> Result<Json<IngestBatchResponse>, ApiError> {
    let accepted = state.ts_store.ingest_samples(&payload.samples).await?;
    Ok(Json(IngestBatchResponse { accepted }))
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
        let samples = state
            .ts_store
            .query_raw_samples(tag_id, params.start, params.end)
            .await?;
        series.push(TagSeries {
            tag_id: tag_id.to_string(),
            samples,
        });
    }

    Ok(Json(SeriesQueryResponse { series }))
}

async fn list_tags(State(state): State<AppState>) -> Result<Json<Vec<Tag>>, ApiError> {
    let tags = state.metadata_store.list_tags().await?;
    Ok(Json(tags))
}

async fn upsert_tag(
    State(state): State<AppState>,
    Json(tag): Json<Tag>,
) -> Result<Json<Tag>, ApiError> {
    if tag.id.trim().is_empty() {
        return Err(ApiError::BadRequest("tag.id must not be empty".to_string()));
    }
    let saved = state.metadata_store.upsert_tag(&tag).await?;
    Ok(Json(saved))
}

pub fn build_router(state: AppState, web_dist_dir: Option<PathBuf>) -> Router {
    let api_router = Router::new()
        .route("/api/v1/health", get(health))
        .route("/api/v1/ingest", post(ingest_samples))
        .route("/api/v1/query/series", get(query_series))
        .route("/api/v1/tags", get(list_tags).post(upsert_tag))
        .with_state(state);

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

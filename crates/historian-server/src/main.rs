use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use historian_server::{
    api::{build_router, AppState},
    storage::{memory::InMemoryStore, timescale::TimescaleStore},
};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,historian_server=debug")),
        )
        .init();

    let bind_addr: SocketAddr = std::env::var("HISTORIAN_BIND_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8080".to_string())
        .parse()?;

    let state = match std::env::var("DATABASE_URL") {
        Ok(database_url) if !database_url.trim().is_empty() => {
            info!("connecting to TimescaleDB storage adapter");
            let store = Arc::new(TimescaleStore::connect(&database_url).await?);
            AppState {
                ts_store: store.clone(),
                metadata_store: store,
            }
        }
        _ => {
            info!("DATABASE_URL not set; using in-memory storage adapter");
            let store = Arc::new(InMemoryStore::new());
            AppState {
                ts_store: store.clone(),
                metadata_store: store,
            }
        }
    };

    let web_dist_dir = PathBuf::from(
        std::env::var("WEB_DIST_DIR").unwrap_or_else(|_| "web/dist".to_string()),
    );
    let static_dir = if web_dist_dir.is_dir() {
        info!(path = %web_dist_dir.display(), "serving built web UI static assets");
        Some(web_dist_dir)
    } else {
        info!(
            path = %web_dist_dir.display(),
            "web/dist not found; serving API only (use Vite dev server or `npm --prefix web run build`)"
        );
        None
    };

    let app = build_router(state, static_dir);
    let listener = tokio::net::TcpListener::bind(bind_addr).await?;
    info!(%bind_addr, "Historian Server listening");
    axum::serve(listener, app).await?;
    Ok(())
}

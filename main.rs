// src/main.rs
//
// Cubing in the Shelter — backend API
//
// Architecture:
//
//   ┌─────────────────────────────────────────────────────┐
//   │  Oref poller (tokio task)                           │
//   │  Polls alerts.json every 2s                         │
//   │  Emits AlertEvent on broadcast channel              │
//   └────────────────────┬────────────────────────────────┘
//                        │  AlertEvent
//   ┌────────────────────▼────────────────────────────────┐
//   │  Alert handler (tokio task)                         │
//   │  Incoming  → CompetitionManager::open_competition() │
//   │  AllClear  → CompetitionManager::close_competition()│
//   └────────────────────┬────────────────────────────────┘
//                        │  StateChangeEvent
//   ┌────────────────────▼────────────────────────────────┐
//   │  Axum HTTP/WS server                                │
//   │  REST endpoints + WebSocket broadcasts              │
//   └─────────────────────────────────────────────────────┘
//
// Configuration (env vars):
//   PORT          — listen port (default 3000)
//   TNOODLE_JAR   — path to TNoodle-WCA.jar (optional, uses fallback if unset)
//   WCA_EVENT     — WCA event ID for scrambles (default "333")
//   RUST_LOG      — log level (default "info")

mod competition;
mod districts;
mod oref;
mod routes;
mod scramble;

use std::net::SocketAddr;
use tokio::sync::RwLock;
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};
use tracing::info;

use competition::CompetitionManager;
use oref::AlertType;
use routes::{AppState, build_router};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // ── Logging ──────────────────────────────────────────────
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into())
        )
        .init();

    info!("🎲 Cubing in the Shelter API starting up");

    // ── Config ───────────────────────────────────────────────
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(3000);

    // ── HTTP client (reused across all Oref requests) ────────
    let oref_client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()?;

    // ── Competition state ────────────────────────────────────
    let (manager, event_rx) = CompetitionManager::new();
    let shared_state = Arc::new(RwLock::new(manager));
    let event_tx = {
        let mgr = shared_state.read().await;
        mgr.event_tx.clone()
    };

    // ── Oref alert poller ────────────────────────────────────
    let mut alert_rx = oref::start_poller(oref_client.clone());

    // ── Alert handler task ───────────────────────────────────
    {
        let state = shared_state.clone();
        tokio::spawn(async move {
            loop {
                match alert_rx.recv().await {
                    Ok(alert) => {
                        let mut mgr = state.write().await;
                        for district in &alert.districts {
                            let key = district.to_string();
                            match alert.alert_type {
                                AlertType::Incoming => {
                                    info!("🚨 Incoming alert for {} (oref_id: {})", key, alert.oref_id);
                                    mgr.open_competition(&key, &alert.oref_id).await;
                                }
                                AlertType::AllClear => {
                                    info!(
                                        "✅ All-clear for {} — publishing results",
                                        key
                                    );
                                    mgr.close_competition(&key);
                                }
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!("Alert handler lagged {} messages", n);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        tracing::error!("Alert channel closed — exiting handler");
                        break;
                    }
                }
            }
        });
    }

    // ── CORS (allow frontend on any origin) ──────────────────
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    // ── Axum router ──────────────────────────────────────────
    let app_state = AppState {
        comp:        shared_state,
        event_rx_tx: event_tx,
    };

    let app = build_router(app_state).layer(cors);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    info!("🚀 Listening on http://{}", addr);
    info!("   WebSocket: ws://{}/ws", addr);
    info!("   Health:    http://{}/health", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

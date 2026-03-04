// src/routes.rs
//
// REST + WebSocket endpoints.
//
// GET  /health                       → liveness check
// GET  /api/districts                → current state of all 3 districts
// GET  /api/districts/:id            → state of one district
// GET  /api/districts/:id/history    → past rounds for a district
// POST /api/results                  → submit a solve result
// GET  /api/alerts/history           → last 24h from Oref
// WS   /ws                           → real-time state change events

use axum::{
    extract::{Path, State, WebSocketUpgrade},
    extract::ws::{Message, WebSocket},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tracing::info;

use crate::competition::{SharedState, StateChangeEvent};

// ────────────────────────────────────────────────────────────
// App state
// ────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct AppState {
    pub comp:         SharedState,
    pub event_rx_tx:  broadcast::Sender<StateChangeEvent>,
}

// ────────────────────────────────────────────────────────────
// Router
// ────────────────────────────────────────────────────────────

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health",                           get(health))
        .route("/api/districts",                    get(get_all_districts))
        .route("/api/districts/:id",                get(get_district))
        .route("/api/results",                      post(submit_result))
        .route("/ws",                               get(ws_handler))
        .with_state(state)
}

// ────────────────────────────────────────────────────────────
// Handlers
// ────────────────────────────────────────────────────────────

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok", "service": "cubing-shelter-api" }))
}

async fn get_all_districts(State(state): State<AppState>) -> impl IntoResponse {
    let mgr = state.comp.read().await;
    let districts: Vec<_> = mgr.districts.values().cloned().collect();
    Json(districts)
}

async fn get_district(
    Path(id): Path<String>,
    State(state): State<AppState>,
) -> Response {
    let mgr = state.comp.read().await;
    match mgr.districts.get(&id) {
        Some(d) => Json(d.clone()).into_response(),
        None => (StatusCode::NOT_FOUND, "District not found").into_response(),
    }
}

// ── Submit attempt ───────────────────────────────────────────

#[derive(Deserialize)]
pub struct SubmitAttemptRequest {
    pub district:        String,
    pub competitor_id:   String,
    pub competitor_name: String,
    /// WCA event ID e.g. "333", "pyram"
    pub event_id:        String,
    /// Time in milliseconds
    pub time_ms:         u64,
    pub dnf:             bool,
}

async fn submit_result(
    State(state): State<AppState>,
    Json(req): Json<SubmitAttemptRequest>,
) -> Response {
    let mut mgr = state.comp.write().await;
    match mgr.submit_attempt(
        &req.district,
        req.competitor_id,
        req.competitor_name,
        req.event_id,
        req.time_ms,
        req.dnf,
    ) {
        Ok(result) => Json(result).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
    }
}

// ── WebSocket ────────────────────────────────────────────────

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, state))
}

async fn handle_ws(mut socket: WebSocket, state: AppState) {
    info!("WebSocket client connected");

    // Send current full state on connect
    {
        let mgr = state.comp.read().await;
        let snapshot: Vec<_> = mgr.districts.values().cloned().collect();
        let msg = serde_json::json!({
            "type":    "snapshot",
            "payload": snapshot,
        });
        if socket.send(Message::Text(msg.to_string())).await.is_err() {
            return;
        }
    }

    // Subscribe to state change events
    let mut rx = state.event_rx_tx.subscribe();

    loop {
        tokio::select! {
            // Forward state changes to client
            Ok(event) = rx.recv() => {
                let msg = serde_json::json!({
                    "type":    "event",
                    "payload": event,
                });
                if socket.send(Message::Text(msg.to_string())).await.is_err() {
                    break;
                }
            }

            // Handle incoming messages (ping / close)
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(d))) => {
                        let _ = socket.send(Message::Pong(d)).await;
                    }
                    _ => {}
                }
            }
        }
    }

    info!("WebSocket client disconnected");
}

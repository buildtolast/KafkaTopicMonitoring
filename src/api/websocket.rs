use crate::models::{DashboardState, WsMessage};

use actix_web::{web, Error, HttpRequest, HttpResponse};
use actix_ws::Message;
use chrono::Utc;
use futures::StreamExt;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

/// Type alias for the shared list of connected WebSocket clients.
///
/// Each client is represented by an unbounded sender that writes frames to
/// its WebSocket connection. When a send fails (client disconnected), the
/// entry is removed during the next broadcast sweep.
pub type WsClients = Arc<RwLock<Vec<tokio::sync::mpsc::UnboundedSender<String>>>>;

/// GET /ws — WebSocket upgrade handler.
///
/// 1. Upgrades the HTTP connection to a WebSocket.
/// 2. Sends the current topology snapshot as the initial message.
/// 3. Registers the client for future broadcast messages.
/// 4. Spawns a task that reads (and discards) client messages and detects disconnect.
pub async fn ws_handler(
    req: HttpRequest,
    body: web::Payload,
    state: web::Data<Arc<RwLock<DashboardState>>>,
    ws_clients: web::Data<WsClients>,
) -> Result<HttpResponse, Error> {
    let (response, mut session, mut msg_stream) = actix_ws::handle(&req, body)?;

    info!("WebSocket client connected");

    // Send initial topology snapshot
    {
        let dashboard = state.read().await;
        let snapshot = WsMessage::TopologySnapshot {
            timestamp: dashboard.last_updated.unwrap_or_else(Utc::now),
            graph: dashboard.topology.clone(),
        };

        if let Ok(json) = serde_json::to_string(&snapshot) {
            if let Err(e) = session.text(json).await {
                warn!("Failed to send initial snapshot: {}", e);
            }
        }
    }

    // Create a channel for this client
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();

    // Register the client
    {
        let mut clients = ws_clients.write().await;
        clients.push(tx);
        info!("WebSocket clients: {}", clients.len());
    }

    // Clone session for the writer task
    let mut write_session = session.clone();

    // Spawn a local task that forwards broadcast messages to this client's WebSocket.
    // Uses actix_web::rt::spawn because actix_ws::Session is !Send.
    let writer = actix_web::rt::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write_session.text(msg).await.is_err() {
                break;
            }
        }
    });

    // Spawn a local task that reads client messages (ping/pong, close, or discard text).
    // Must use actix_web::rt::spawn because actix_ws::MessageStream is !Send.
    actix_web::rt::spawn(async move {
        while let Some(Ok(msg)) = msg_stream.next().await {
            match msg {
                Message::Ping(data) => {
                    if session.pong(&data).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => {
                    debug!("WebSocket client sent close frame");
                    break;
                }
                Message::Text(_) => {
                    // Client messages are not expected; ignore
                    debug!("Received unexpected text from WebSocket client");
                }
                _ => {}
            }
        }

        // Client disconnected — abort the writer task
        writer.abort();
        info!("WebSocket client disconnected");
    });

    Ok(response)
}

/// Broadcast a JSON message to all connected WebSocket clients.
///
/// Sends the message to each client's channel. Clients that have disconnected
/// (closed sender) are removed from the list.
pub async fn broadcast(clients: &WsClients, message: &str) {
    let mut clients_guard = clients.write().await;
    let initial_count = clients_guard.len();

    // Retain only clients that are still connected
    clients_guard.retain(|tx| tx.send(message.to_string()).is_ok());

    let removed = initial_count - clients_guard.len();
    if removed > 0 {
        debug!(
            "Broadcast: removed {} disconnected clients ({} remaining)",
            removed,
            clients_guard.len()
        );
    }
}

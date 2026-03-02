use crate::config::AppConfig;
use crate::error::KfwError;
use crate::models::DashboardState;

use actix_web::{web, HttpResponse};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;

/// Lazy-initialized server start time for uptime tracking.
static START_TIME: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

fn start_time() -> &'static Instant {
    START_TIME.get_or_init(Instant::now)
}

/// GET /api/topology — Return the full topology graph as JSON.
pub async fn get_topology(
    state: web::Data<Arc<RwLock<DashboardState>>>,
) -> Result<HttpResponse, KfwError> {
    let dashboard = state.read().await;
    Ok(HttpResponse::Ok().json(&dashboard.topology))
}

/// GET /api/metrics/{app_id} — Return metrics for a specific application.
///
/// Searches both nodes and edges for the given app ID, returning the app node
/// metadata plus all edges (produce and consume) associated with it.
pub async fn get_app_metrics(
    state: web::Data<Arc<RwLock<DashboardState>>>,
    path: web::Path<String>,
) -> Result<HttpResponse, KfwError> {
    let app_id = path.into_inner();
    let dashboard = state.read().await;

    // Find the app node
    let qualified_id = if app_id.starts_with("app:") {
        app_id.clone()
    } else {
        format!("app:{}", app_id)
    };

    let app_node = dashboard
        .topology
        .nodes
        .iter()
        .find(|n| n.id == qualified_id);

    let app_node = match app_node {
        Some(node) => node,
        None => {
            return Ok(HttpResponse::NotFound().json(serde_json::json!({
                "error": "Not Found",
                "message": format!("Application '{}' not found in topology", app_id),
            })));
        }
    };

    // Collect all edges involving this app
    let produce_edges: Vec<_> = dashboard
        .topology
        .edges
        .iter()
        .filter(|e| e.source == qualified_id)
        .collect();

    let consume_edges: Vec<_> = dashboard
        .topology
        .edges
        .iter()
        .filter(|e| e.target == qualified_id)
        .collect();

    let response = serde_json::json!({
        "node": app_node,
        "produce_edges": produce_edges,
        "consume_edges": consume_edges,
    });

    Ok(HttpResponse::Ok().json(response))
}

/// GET /api/health — Health check endpoint.
///
/// Returns server status, version, and uptime.
pub async fn health_check(
    state: web::Data<Arc<RwLock<DashboardState>>>,
) -> Result<HttpResponse, KfwError> {
    let dashboard = state.read().await;
    let uptime = start_time().elapsed();

    let response = serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_secs": uptime.as_secs(),
        "last_updated": dashboard.last_updated,
        "topology_nodes": dashboard.topology.nodes.len(),
        "topology_edges": dashboard.topology.edges.len(),
    });

    Ok(HttpResponse::Ok().json(response))
}

/// GET /api/config — Return safe config subset (no secrets).
pub async fn get_config(
    config: web::Data<AppConfig>,
) -> Result<HttpResponse, KfwError> {
    Ok(HttpResponse::Ok().json(config.safe_subset()))
}

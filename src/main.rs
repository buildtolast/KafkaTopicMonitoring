use actix_web::{web, App, HttpServer, middleware};
use actix_cors::Cors;
use std::collections::HashSet;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{info, warn};

use kafka_workflow::config::{AppConfig, SecurityConfig};
use kafka_workflow::models::DashboardState;
use kafka_workflow::{api, collector, frontend};

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // Parse config from CLI args + env vars
    let config = AppConfig::from_args_and_env();

    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&config.log_level)),
        )
        .init();

    info!("KafkaWorkflow v{}", env!("CARGO_PKG_VERSION"));
    info!("Config: {:?}", config);

    // Shared state
    let state = Arc::new(RwLock::new(DashboardState::default()));
    let ws_clients: api::websocket::WsClients = Arc::new(RwLock::new(Vec::new()));

    // Shared mutable broker connection state (for runtime changes via API)
    let brokers_shared = Arc::new(RwLock::new(config.kafka_bootstrap_servers.clone()));
    let security_shared: Arc<RwLock<SecurityConfig>> =
        Arc::new(RwLock::new(SecurityConfig::from_app_config(&config)));
    let topic_filter: Arc<RwLock<HashSet<String>>> = Arc::new(RwLock::new(HashSet::new()));
    let collector_generation = Arc::new(AtomicU64::new(0));
    let cluster_name: Arc<RwLock<Option<String>>> = Arc::new(RwLock::new(None));

    // Start background collector
    let collector_state = state.clone();
    let collector_ws = ws_clients.clone();
    let collector_config = config.clone();
    let collector_brokers = brokers_shared.clone();
    let collector_security = security_shared.clone();
    let collector_filter = topic_filter.clone();
    let collector_gen = collector_generation.clone();
    let collector_cluster = cluster_name.clone();
    tokio::spawn(async move {
        if let Err(e) = collector::run_collector(
            collector_config,
            collector_state,
            collector_ws,
            collector_brokers,
            collector_security,
            collector_filter,
            collector_gen,
            collector_cluster,
        )
        .await
        {
            warn!("Collector stopped: {}", e);
        }
    });

    let bind_addr = format!("{}:{}", config.server_host, config.server_port);
    info!("Starting server on {}", bind_addr);
    info!("Dashboard: http://{}", bind_addr);
    info!("Default layout: {}", config.default_layout);

    let config_data = web::Data::new(config.clone());
    let state_data = web::Data::new(state);
    let ws_data = web::Data::new(ws_clients);
    let brokers_data = web::Data::new(brokers_shared);
    let security_data = web::Data::new(security_shared);
    let topic_filter_data = web::Data::new(topic_filter);
    let generation_data = web::Data::new(collector_generation);
    let cluster_name_data = web::Data::new(cluster_name);

    HttpServer::new(move || {
        let cors = Cors::default()
            .allow_any_origin()
            .allow_any_method()
            .allow_any_header();

        App::new()
            .wrap(cors)
            .wrap(middleware::Logger::default())
            .app_data(config_data.clone())
            .app_data(state_data.clone())
            .app_data(ws_data.clone())
            .app_data(brokers_data.clone())
            .app_data(security_data.clone())
            .app_data(topic_filter_data.clone())
            .app_data(generation_data.clone())
            .app_data(cluster_name_data.clone())
            // API routes
            .service(
                web::scope("/api")
                    .route("/topology", web::get().to(api::routes::get_topology))
                    .route("/metrics/{app_id}", web::get().to(api::routes::get_app_metrics))
                    .route("/health", web::get().to(api::routes::health_check))
                    .route("/config", web::get().to(api::routes::get_config))
                    // Broker connection
                    .route("/broker", web::get().to(api::broker::get_broker))
                    .route("/broker", web::post().to(api::broker::set_broker))
                    // Topic selection
                    .route("/topics/available", web::get().to(api::broker::get_available_topics))
                    .route("/topics/filter", web::post().to(api::broker::set_topic_filter))
            )
            // WebSocket
            .route("/ws", web::get().to(api::websocket::ws_handler))
            // Frontend (catch-all)
            .default_service(web::get().to(frontend::serve_index))
    })
    .bind(&bind_addr)?
    .run()
    .await
}

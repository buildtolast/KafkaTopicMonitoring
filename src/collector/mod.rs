pub mod admin_client;
pub mod jmx_scraper;

use crate::aggregator;
use crate::api::websocket::{self, WsClients};
use crate::config::AppConfig;
use crate::error::KfwError;
use crate::models::{AppMappingConfig, DashboardState, WsMessage};
use admin_client::KafkaCollector;
use jmx_scraper::JolokiaScraper;

use chrono::Utc;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{self, Duration};
use tracing::{debug, info, warn};

/// Load application identity mappings from the configured YAML file.
///
/// Returns an empty config if the file doesn't exist or can't be parsed,
/// logging a warning instead of failing.
fn load_app_mappings(path: &str) -> AppMappingConfig {
    match std::fs::read_to_string(path) {
        Ok(contents) => match serde_yaml::from_str(&contents) {
            Ok(config) => {
                info!("Loaded {} app mappings from {}", {
                    let c: &AppMappingConfig = &config;
                    c.mappings.len()
                }, path);
                config
            }
            Err(e) => {
                warn!("Failed to parse app mappings from {}: {}", path, e);
                AppMappingConfig::default()
            }
        },
        Err(e) => {
            warn!("Could not read app mappings file {}: {} (using empty mappings)", path, e);
            AppMappingConfig::default()
        }
    }
}

/// Run the background collector loop.
///
/// This function drives the entire data collection pipeline:
///   1. Create Kafka AdminClient and optional JMX scraper
///   2. On each tick: collect Kafka metadata + JMX metrics
///   3. Merge results via the aggregator into a TopologyGraph
///   4. Update the shared DashboardState
///   5. Broadcast the new topology to all WebSocket clients
pub async fn run_collector(
    config: AppConfig,
    state: Arc<RwLock<DashboardState>>,
    ws_clients: WsClients,
) -> Result<(), KfwError> {
    info!("Starting collector (poll interval: {}s)", config.poll_interval_secs);

    // Initialize Kafka admin client
    let kafka_collector = KafkaCollector::new(&config)?;

    // Initialize optional JMX scraper
    let jmx_scraper = config.kafka_jmx_endpoints.as_ref().map(|endpoints| {
        info!("JMX scraping enabled for endpoints: {}", endpoints);
        JolokiaScraper::new(endpoints)
    });

    // Load application identity mappings
    let app_mappings = load_app_mappings(&config.app_mapping_file);

    let mut interval = time::interval(Duration::from_secs(config.poll_interval_secs));

    loop {
        interval.tick().await;
        debug!("Collector tick");

        // Collect Kafka cluster state
        let kafka_snapshot = match kafka_collector.collect().await {
            Ok(snapshot) => {
                debug!(
                    "Kafka snapshot: {} topics, {} consumer groups",
                    snapshot.topics.len(),
                    snapshot.consumer_groups.len()
                );
                snapshot
            }
            Err(e) => {
                warn!("Kafka collection failed: {} (will retry next tick)", e);
                continue;
            }
        };

        // Collect JMX metrics (optional — empty if not configured)
        let jmx_metrics = match &jmx_scraper {
            Some(scraper) => match scraper.scrape().await {
                Ok(metrics) => {
                    debug!(
                        "JMX metrics: {} topic rates, {} producer rates",
                        metrics.topic_rates.len(),
                        metrics.producer_rates.len()
                    );
                    metrics
                }
                Err(e) => {
                    warn!("JMX scrape failed: {} (using empty metrics)", e);
                    Default::default()
                }
            },
            None => Default::default(),
        };

        // Build topology graph
        let topology = aggregator::build_topology(
            &kafka_snapshot,
            &jmx_metrics,
            &app_mappings,
        );

        let now = Utc::now();

        // Update shared state
        {
            let mut dashboard = state.write().await;
            dashboard.topology = topology.clone();
            dashboard.last_updated = Some(now);
        }

        // Broadcast to WebSocket clients
        let msg = WsMessage::TopologySnapshot {
            timestamp: now,
            graph: topology,
        };

        if let Ok(json) = serde_json::to_string(&msg) {
            websocket::broadcast(&ws_clients, &json).await;
        } else {
            warn!("Failed to serialize topology snapshot for WebSocket broadcast");
        }
    }
}

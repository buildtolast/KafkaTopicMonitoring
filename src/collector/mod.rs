pub mod admin_client;

use crate::aggregator;
use crate::api::websocket::{self, WsClients};
use crate::config::{AppConfig, SharedSecurityConfig};
use crate::error::KfwError;
use crate::models::{AppMappingConfig, DashboardState, WsMessage};
use admin_client::KafkaCollector;

use chrono::Utc;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{self, Duration};
use tracing::{debug, info, warn};

/// Shared set of topic names to filter the topology to.
/// Empty = show all topics.
pub type SharedTopicFilter = Arc<RwLock<HashSet<String>>>;

/// Monotonically increasing generation counter. Bumped when the broker or
/// security config changes at runtime, signalling the collector to recreate
/// its Kafka client.
pub type CollectorGeneration = Arc<AtomicU64>;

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
///   1. Create Kafka AdminClient (recreated when generation changes)
///   2. On each tick: collect Kafka metadata + watermark-based topic rates
///   3. Merge results via the aggregator into a TopologyGraph
///   4. Update the shared DashboardState
///   5. Broadcast the new topology to all WebSocket clients
pub async fn run_collector(
    config: AppConfig,
    state: Arc<RwLock<DashboardState>>,
    ws_clients: WsClients,
    brokers: Arc<RwLock<String>>,
    security: SharedSecurityConfig,
    topic_filter: SharedTopicFilter,
    generation: CollectorGeneration,
) -> Result<(), KfwError> {
    info!("Starting collector (poll interval: {}s)", config.poll_interval_secs);

    // Initialize Kafka admin client (mutable for watermark tracking)
    let mut kafka_collector = KafkaCollector::new(&config)?;
    let mut current_gen = generation.load(Ordering::Relaxed);

    // Load application identity mappings
    let app_mappings = load_app_mappings(&config.app_mapping_file);

    let mut interval = time::interval(Duration::from_secs(config.poll_interval_secs));
    let retry_delay = Duration::from_secs(10);
    let mut consecutive_failures: u32 = 0;

    loop {
        interval.tick().await;

        // After a failure, wait 10s before retrying instead of spamming every tick
        if consecutive_failures > 0 {
            debug!("Broker unavailable, waiting {}s before retry", retry_delay.as_secs());
            time::sleep(retry_delay).await;
        }

        debug!("Collector tick");

        // Check if broker config changed — recreate collector if so
        let latest_gen = generation.load(Ordering::Relaxed);
        if latest_gen != current_gen {
            info!("Broker config changed (gen {} -> {}), recreating collector", current_gen, latest_gen);
            let new_brokers = brokers.read().await.clone();
            let new_security = security.read().await.clone();
            match KafkaCollector::new_from_security(&new_brokers, &new_security) {
                Ok(new_collector) => {
                    kafka_collector = new_collector;
                    current_gen = latest_gen;
                    consecutive_failures = 0;
                    info!(brokers = %new_brokers, "Collector reconnected to new broker");
                }
                Err(e) => {
                    consecutive_failures += 1;
                    if consecutive_failures == 1 {
                        warn!("Failed to recreate collector: {} (retrying every {}s)", e, retry_delay.as_secs());
                    }
                    continue;
                }
            }
        }

        // Read current topic filter
        let filter = topic_filter.read().await.clone();

        // Collect Kafka cluster state + watermark-based topic rates
        let kafka_snapshot = match kafka_collector.collect_filtered(&filter).await {
            Ok(snapshot) => {
                if consecutive_failures > 0 {
                    info!("Kafka connection restored after {} failed attempts", consecutive_failures);
                }
                consecutive_failures = 0;
                debug!(
                    "Kafka snapshot: {} topics, {} consumer groups, {} topic rates",
                    snapshot.topics.len(),
                    snapshot.consumer_groups.len(),
                    snapshot.topic_rates.len(),
                );
                snapshot
            }
            Err(e) => {
                consecutive_failures += 1;
                if consecutive_failures == 1 {
                    warn!("Kafka collection failed: {} (retrying every {}s)", e, retry_delay.as_secs());
                }
                continue;
            }
        };

        // Build topology graph
        let topology = aggregator::build_topology(
            &kafka_snapshot,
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

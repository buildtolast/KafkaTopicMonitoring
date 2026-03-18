pub mod admin_client;

use crate::aggregator;
use crate::api::websocket::{self, WsClients};
use crate::config::{AppConfig, SharedSecurityConfig};
use crate::error::KfwError;
use crate::models::{AppMappingConfig, DashboardState, FlowDirection, NodeKind, TopicInfo, TopicPreviewEntry, TopologyGraph, WsMessage};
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

/// Shared cluster name (set via the broker API).
pub type SharedClusterName = Arc<RwLock<Option<String>>>;

/// Load application identity mappings from a YAML file.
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

/// Load app mappings with per-cluster directory resolution.
///
/// Resolution order:
///   1. `<mapping_dir>/<cluster_name>/app-mappings.yaml` (if cluster_name is set)
///   2. `<fallback_file>` (the global app-mappings.yaml)
///   3. Empty mappings
fn load_cluster_app_mappings(
    mapping_dir: &str,
    cluster_name: Option<&str>,
    fallback_file: &str,
) -> AppMappingConfig {
    if let Some(name) = cluster_name {
        if !name.is_empty() {
            let cluster_path = format!("{}/{}/app-mappings.yaml", mapping_dir, name);
            if std::path::Path::new(&cluster_path).exists() {
                info!("Loading cluster-specific app mappings: {}", cluster_path);
                return load_app_mappings(&cluster_path);
            }
            debug!(
                "No cluster-specific mappings at {} — falling back to {}",
                cluster_path, fallback_file
            );
        }
    }
    load_app_mappings(fallback_file)
}

/// Run the background collector loop.
///
/// This function drives the entire data collection pipeline:
///   1. Create Kafka AdminClient (recreated when generation changes)
///   2. On each tick: collect Kafka metadata + watermark-based topic rates
///   3. Merge results via the aggregator into a TopologyGraph
///   4. Update the shared DashboardState
///   5. Broadcast the new topology to all WebSocket clients
/// Broadcast collector warning messages to all connected WS clients.
fn broadcast_warnings(ws_clients: &WsClients, warnings: &[String]) {
    let msg = WsMessage::CollectorWarnings {
        warnings: warnings.to_vec(),
    };
    if let Ok(json) = serde_json::to_string(&msg) {
        if let Ok(clients) = ws_clients.try_read() {
            for tx in clients.iter() {
                let _ = tx.send(json.clone());
            }
        }
    }
}

/// Broadcast a topic preview to all connected WS clients so the UI can
/// render topic nodes in the center column before watermarks are fetched.
fn broadcast_topic_preview(ws_clients: &WsClients, topics: &[TopicInfo]) {
    let entries: Vec<TopicPreviewEntry> = topics
        .iter()
        .map(|t| TopicPreviewEntry {
            name: t.name.clone(),
            partitions: t.partitions,
            replication_factor: t.replication_factor,
        })
        .collect();
    let msg = WsMessage::TopicPreview { topics: entries };
    if let Ok(json) = serde_json::to_string(&msg) {
        if let Ok(clients) = ws_clients.try_read() {
            for tx in clients.iter() {
                let _ = tx.send(json.clone());
            }
        }
    }
}

/// Broadcast a collector status message to all connected WS clients.
fn broadcast_status(ws_clients: &WsClients, message: &str, step: u32, total_steps: u32, detail: Option<&str>) {
    let msg = WsMessage::CollectorStatus {
        message: message.to_string(),
        step,
        total_steps,
        detail: detail.map(|s| s.to_string()),
    };
    if let Ok(json) = serde_json::to_string(&msg) {
        if let Ok(clients) = ws_clients.try_read() {
            for tx in clients.iter() {
                let _ = tx.send(json.clone());
            }
        }
    }
}

pub async fn run_collector(
    config: AppConfig,
    state: Arc<RwLock<DashboardState>>,
    ws_clients: WsClients,
    brokers: Arc<RwLock<String>>,
    security: SharedSecurityConfig,
    topic_filter: SharedTopicFilter,
    generation: CollectorGeneration,
    cluster_name: SharedClusterName,
) -> Result<(), KfwError> {
    info!("Starting collector (poll interval: {}s)", config.poll_interval_secs);

    let retry_delay = Duration::from_secs(10);

    // Try creating the initial Kafka collector in a retry loop.
    // Both KafkaCollector::new() and verify_connection() are synchronous
    // blocking calls (rdkafka FFI / SSL handshakes), so they MUST run on
    // spawn_blocking to avoid starving the tokio runtime — otherwise the
    // HTTP server can't start and the UI won't load.
    let mut kafka_collector;
    let mut init_attempts = 0u32;
    loop {
        broadcast_status(
            &ws_clients,
            "Creating Kafka consumers\u{2026}",
            1, 3,
            Some("Initializing connection"),
        );

        // Yield to let the HTTP server start, then create consumer on blocking thread
        tokio::task::yield_now().await;
        let cfg = config.clone();
        let create_result = tokio::task::spawn_blocking(move || {
            KafkaCollector::new(&cfg)
        }).await;

        match create_result {
            Ok(Ok(c)) => {
                // Consumer created — now verify credentials + connectivity
                // by fetching cluster metadata (first real broker round-trip).
                broadcast_status(
                    &ws_clients,
                    "Verifying broker credentials\u{2026}",
                    2, 3,
                    Some(&format!("Connecting to {}", config.kafka_bootstrap_servers)),
                );

                let verify_result = tokio::task::spawn_blocking(move || {
                    let result = c.verify_connection();
                    (c, result)
                }).await;

                match verify_result {
                    Ok((c, Ok((broker_count, topic_count)))) => {
                        info!(
                            "Broker connection verified: {} broker(s), {} topic(s) on {}",
                            broker_count, topic_count, config.kafka_bootstrap_servers
                        );
                        if config.kafka_security_protocol != "PLAINTEXT" {
                            info!(
                                "Authentication successful (protocol: {}, mechanism: {})",
                                config.kafka_security_protocol,
                                config.kafka_sasl_mechanism.as_deref().unwrap_or("none"),
                            );
                        }
                        broadcast_status(
                            &ws_clients,
                            "Connected",
                            3, 3,
                            Some(&format!("{} broker(s), {} topic(s)", broker_count, topic_count)),
                        );
                        kafka_collector = c;
                        break;
                    }
                    Ok((_c, Err(e))) => {
                        init_attempts += 1;
                        let err_str = e.to_string();
                        let is_auth = err_str.to_lowercase().contains("authentication")
                            || err_str.to_lowercase().contains("authorized")
                            || err_str.to_lowercase().contains("sasl");
                        if is_auth {
                            warn!(
                                "Authentication FAILED for {} (protocol: {}, mechanism: {}): {}",
                                config.kafka_bootstrap_servers,
                                config.kafka_security_protocol,
                                config.kafka_sasl_mechanism.as_deref().unwrap_or("none"),
                                err_str,
                            );
                        } else {
                            warn!(
                                "Broker connection failed for {}: {} (retrying every {}s)",
                                config.kafka_bootstrap_servers, err_str, retry_delay.as_secs()
                            );
                        }
                        broadcast_warnings(
                            &ws_clients,
                            &[format!("Connection failed: {}", err_str)],
                        );
                        time::sleep(retry_delay).await;
                    }
                    Err(e) => {
                        init_attempts += 1;
                        warn!("Verify connection task panicked: {}", e);
                        time::sleep(retry_delay).await;
                    }
                }
            }
            Ok(Err(e)) => {
                init_attempts += 1;
                let err_str = e.to_string();
                if init_attempts == 1 {
                    warn!(
                        "Failed to create Kafka consumer: {} (retrying every {}s)",
                        err_str, retry_delay.as_secs()
                    );
                }
                broadcast_warnings(
                    &ws_clients,
                    &[format!("Kafka consumer creation failed: {}", err_str)],
                );
                time::sleep(retry_delay).await;
            }
            Err(e) => {
                init_attempts += 1;
                warn!("Kafka consumer creation task panicked: {}", e);
                time::sleep(retry_delay).await;
            }
        }
    }
    if init_attempts > 0 {
        info!("Kafka connection established after {} retries", init_attempts);
    }

    let mut current_gen = generation.load(Ordering::Relaxed);

    // Load application identity mappings (cluster-specific if set, else global fallback)
    let initial_cname = cluster_name.read().await.clone();
    let mut app_mappings = load_cluster_app_mappings(
        &config.app_mapping_dir,
        initial_cname.as_deref(),
        &config.app_mapping_file,
    );

    let mut interval = time::interval(Duration::from_secs(config.poll_interval_secs));
    let mut consecutive_failures: u32 = 0;
    let mut last_topo_fingerprint: u64 = 0;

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

                    // Reload app mappings for the (possibly new) cluster
                    let cname = cluster_name.read().await.clone();
                    app_mappings = load_cluster_app_mappings(
                        &config.app_mapping_dir,
                        cname.as_deref(),
                        &config.app_mapping_file,
                    );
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

        // Collect Kafka cluster state + watermark-based topic rates.
        // Pass a status callback that broadcasts progress to all WS clients,
        // and a topic-preview callback so the UI can render topic nodes early.
        let ws_ref = &ws_clients;
        let status_sender = |message: &str, step: u32, total_steps: u32, detail: Option<&str>| {
            broadcast_status(ws_ref, message, step, total_steps, detail);
        };
        let topic_preview_sender = |topics: &[TopicInfo]| {
            broadcast_topic_preview(ws_ref, topics);
        };
        let kafka_snapshot = match kafka_collector.collect_filtered(&filter, Some(status_sender), Some(topic_preview_sender)).await {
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
                let err_str = e.to_string();
                if consecutive_failures == 1 {
                    warn!("Kafka collection failed: {} (retrying every {}s)", err_str, retry_delay.as_secs());
                }
                // Broadcast error as a warning so the UI shows it
                let err_msg = WsMessage::CollectorWarnings {
                    warnings: vec![format!("Collection failed: {}", err_str)],
                };
                if let Ok(json) = serde_json::to_string(&err_msg) {
                    websocket::broadcast(&ws_clients, &json).await;
                }
                continue;
            }
        };

        // Broadcast any warnings (ACL issues, auth failures, etc.)
        if !kafka_snapshot.warnings.is_empty() {
            let warn_msg = WsMessage::CollectorWarnings {
                warnings: kafka_snapshot.warnings.clone(),
            };
            if let Ok(json) = serde_json::to_string(&warn_msg) {
                websocket::broadcast(&ws_clients, &json).await;
            }
        }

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

        // Export topology summary to file when structure changes
        let fp = topology_fingerprint(&topology);
        if fp != last_topo_fingerprint {
            export_topology_summary(&topology);
            last_topo_fingerprint = fp;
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

/// Fingerprint of topology structure (node IDs + edge pairs) to detect changes.
fn topology_fingerprint(topology: &TopologyGraph) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    // Hash node count + IDs + labels
    topology.nodes.len().hash(&mut hasher);
    for node in &topology.nodes {
        node.id.hash(&mut hasher);
        node.label.hash(&mut hasher);
    }
    // Hash edge count + pairs
    topology.edges.len().hash(&mut hasher);
    for edge in &topology.edges {
        edge.source.hash(&mut hasher);
        edge.target.hash(&mut hasher);
    }
    hasher.finish()
}

/// Write a human-readable topology summary to `topology.txt`.
///
/// Lists all producers, consumers, topics, and their data flow relationships
/// so the topology can be reviewed offline.
fn export_topology_summary(topology: &TopologyGraph) {
    use std::collections::BTreeMap;
    use std::fmt::Write as FmtWrite;

    let mut out = String::new();
    let _ = writeln!(out, "# KafkaWorkflow — Topology Summary");
    let _ = writeln!(out, "# Generated: {}", Utc::now().format("%Y-%m-%d %H:%M:%S UTC"));
    let _ = writeln!(out);

    // Classify nodes
    let mut producers: BTreeMap<&str, &str> = BTreeMap::new();
    let mut consumers: BTreeMap<&str, &str> = BTreeMap::new();
    let mut topics: BTreeMap<&str, (u32, u32)> = BTreeMap::new(); // name → (partitions, replication)

    for node in &topology.nodes {
        match node.kind {
            NodeKind::Topic => {
                let name = node.id.strip_prefix("topic:").unwrap_or(&node.id);
                let partitions = node.metadata.partitions.unwrap_or(0);
                let replication = node.metadata.replication.unwrap_or(0);
                topics.insert(name, (partitions, replication));
            }
            NodeKind::App => {
                // Will classify as producer/consumer based on edges below
            }
        }
    }

    // Build node label map and classify apps by role
    let label_map: BTreeMap<&str, &str> = topology
        .nodes
        .iter()
        .filter(|n| n.kind == NodeKind::App)
        .map(|n| (n.id.as_str(), n.label.as_str()))
        .collect();

    for edge in &topology.edges {
        match edge.direction {
            FlowDirection::Produce => {
                if let Some(&label) = label_map.get(edge.source.as_str()) {
                    producers.insert(&edge.source, label);
                }
            }
            FlowDirection::Consume => {
                if let Some(&label) = label_map.get(edge.target.as_str()) {
                    consumers.insert(&edge.target, label);
                }
            }
        }
    }

    // ── Producers ──
    let _ = writeln!(out, "## Producers ({})", producers.len());
    let _ = writeln!(out);
    for (id, label) in &producers {
        let app_id = id.strip_prefix("app:").unwrap_or(id);
        let is_auto = topology
            .nodes
            .iter()
            .any(|n| n.id == *id && n.metadata.auto_detected);
        let tag = if is_auto { " [auto-detected]" } else { "" };
        let _ = writeln!(out, "  - {}{}", label, tag);
        if *label != app_id {
            let _ = writeln!(out, "    id: {}", app_id);
        }
        // List topics this producer writes to
        let mut produced_topics: Vec<(&str, f64)> = topology
            .edges
            .iter()
            .filter(|e| e.source == *id && e.direction == FlowDirection::Produce)
            .map(|e| {
                let t = e.target.strip_prefix("topic:").unwrap_or(&e.target);
                (t, e.metrics.messages_per_sec)
            })
            .collect();
        produced_topics.sort_by(|a, b| a.0.cmp(b.0));
        for (topic, rate) in &produced_topics {
            let _ = writeln!(out, "    → {} ({:.0} msg/s)", topic, rate);
        }
    }
    let _ = writeln!(out);

    // ── Consumers ──
    let _ = writeln!(out, "## Consumers ({})", consumers.len());
    let _ = writeln!(out);
    for (id, label) in &consumers {
        let app_id = id.strip_prefix("app:").unwrap_or(id);
        let _ = writeln!(out, "  - {}", label);
        if *label != app_id {
            let _ = writeln!(out, "    id: {}", app_id);
        }
        // List consumer groups
        if let Some(node) = topology.nodes.iter().find(|n| n.id == *id) {
            if !node.metadata.consumer_groups.is_empty() {
                let _ = writeln!(
                    out,
                    "    groups: {}",
                    node.metadata.consumer_groups.join(", ")
                );
            }
        }
        // List topics this consumer reads from
        let mut consumed_topics: Vec<(&str, f64, u64)> = topology
            .edges
            .iter()
            .filter(|e| e.target == *id && e.direction == FlowDirection::Consume)
            .map(|e| {
                let t = e.source.strip_prefix("topic:").unwrap_or(&e.source);
                (t, e.metrics.messages_per_sec, e.metrics.lag.unwrap_or(0))
            })
            .collect();
        consumed_topics.sort_by(|a, b| a.0.cmp(b.0));
        for (topic, rate, lag) in &consumed_topics {
            let lag_str = if *lag > 0 {
                format!(", lag {}", lag)
            } else {
                String::new()
            };
            let _ = writeln!(out, "    ← {} ({:.0} msg/s{})", topic, rate, lag_str);
        }
    }
    let _ = writeln!(out);

    // ── Topics ──
    let _ = writeln!(out, "## Topics ({})", topics.len());
    let _ = writeln!(out);
    for (name, (partitions, replication)) in &topics {
        let _ = writeln!(
            out,
            "  - {} (partitions: {}, replication: {})",
            name, partitions, replication
        );
        // List producers → topic
        let mut prods: Vec<&str> = topology
            .edges
            .iter()
            .filter(|e| {
                e.direction == FlowDirection::Produce
                    && e.target == format!("topic:{}", name)
            })
            .filter_map(|e| label_map.get(e.source.as_str()).copied())
            .collect();
        prods.sort();
        prods.dedup();
        // List topic → consumers
        let mut cons: Vec<&str> = topology
            .edges
            .iter()
            .filter(|e| {
                e.direction == FlowDirection::Consume
                    && e.source == format!("topic:{}", name)
            })
            .filter_map(|e| label_map.get(e.target.as_str()).copied())
            .collect();
        cons.sort();
        cons.dedup();
        if !prods.is_empty() {
            let _ = writeln!(out, "    producers: {}", prods.join(", "));
        }
        if !cons.is_empty() {
            let _ = writeln!(out, "    consumers: {}", cons.join(", "));
        }
    }
    let _ = writeln!(out);

    // ── Data Flows ──
    let _ = writeln!(out, "## Data Flows");
    let _ = writeln!(out);
    for (id, label) in &producers {
        let produced: Vec<_> = topology
            .edges
            .iter()
            .filter(|e| e.source == *id && e.direction == FlowDirection::Produce)
            .collect();
        for pe in &produced {
            let topic = pe.target.strip_prefix("topic:").unwrap_or(&pe.target);
            // Find consumers of this topic
            let topic_consumers: Vec<&str> = topology
                .edges
                .iter()
                .filter(|e| e.source == pe.target && e.direction == FlowDirection::Consume)
                .filter_map(|e| label_map.get(e.target.as_str()).copied())
                .collect();
            for cons in &topic_consumers {
                let _ = writeln!(out, "  {} → [{}] → {}", label, topic, cons);
            }
            if topic_consumers.is_empty() {
                let _ = writeln!(out, "  {} → [{}] → (no consumers)", label, topic);
            }
        }
    }

    if let Err(e) = std::fs::write("topology.txt", &out) {
        warn!("Failed to write topology.txt: {}", e);
    }
}

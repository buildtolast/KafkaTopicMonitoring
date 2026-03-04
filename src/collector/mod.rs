pub mod admin_client;

use crate::aggregator;
use crate::api::websocket::{self, WsClients};
use crate::config::{AppConfig, SharedSecurityConfig};
use crate::error::KfwError;
use crate::models::{AppMappingConfig, DashboardState, FlowDirection, NodeKind, TopologyGraph, WsMessage};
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

        // Export topology summary to file when structure changes
        let fp = topology_fingerprint(&topology);
        if fp != last_topo_fingerprint {
            export_topology_summary(&topology);
            export_topology_svg(&topology);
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

/// Export topology as an SVG diagram to `topology.svg`.
///
/// Generates a Sankey-style 3-column layout (Producers → Topics → Consumers)
/// with Bézier curve connections, matching the dashboard's dark theme.
fn export_topology_svg(topology: &TopologyGraph) {
    use std::collections::BTreeMap;
    use std::fmt::Write as FmtWrite;

    // ── Topic color palette (matches frontend TOPIC_PALETTE) ──
    const COLORS: &[&str] = &[
        "#f59e0b", "#a78bfa", "#34d399", "#38bdf8", "#fb923c",
        "#f472b6", "#22d3ee", "#a3e635", "#e879f9", "#facc15",
        "#2dd4bf", "#818cf8", "#fb7185", "#4ade80", "#c084fc",
    ];
    const BG_COLORS: &[&str] = &[
        "#2a1a00", "#1a1530", "#05200f", "#0a1828", "#2a1200",
        "#2a0a1e", "#0a2028", "#1a2200", "#200a28", "#2a2200",
        "#052820", "#141830", "#2a0a14", "#0a2810", "#1a0a28",
    ];

    // ── Classify nodes by role ──
    let mut producer_ids: BTreeMap<&str, &str> = BTreeMap::new(); // id → label
    let mut consumer_ids: BTreeMap<&str, &str> = BTreeMap::new();
    let mut topic_list: Vec<&str> = Vec::new(); // sorted topic names (without prefix)

    let label_map: BTreeMap<&str, &str> = topology
        .nodes
        .iter()
        .filter(|n| n.kind == NodeKind::App)
        .map(|n| (n.id.as_str(), n.label.as_str()))
        .collect();

    let auto_map: BTreeMap<&str, bool> = topology
        .nodes
        .iter()
        .filter(|n| n.kind == NodeKind::App)
        .map(|n| (n.id.as_str(), n.metadata.auto_detected))
        .collect();

    for edge in &topology.edges {
        match edge.direction {
            FlowDirection::Produce => {
                if let Some(&label) = label_map.get(edge.source.as_str()) {
                    producer_ids.insert(&edge.source, label);
                }
            }
            FlowDirection::Consume => {
                if let Some(&label) = label_map.get(edge.target.as_str()) {
                    consumer_ids.insert(&edge.target, label);
                }
            }
        }
    }

    for node in &topology.nodes {
        if node.kind == NodeKind::Topic {
            topic_list.push(node.id.strip_prefix("topic:").unwrap_or(&node.id));
        }
    }
    topic_list.sort();

    if topic_list.is_empty() && producer_ids.is_empty() && consumer_ids.is_empty() {
        return; // nothing to draw
    }

    // Assign colors to topics (deterministic, alphabetical order)
    let topic_color: BTreeMap<&str, (&str, &str)> = topic_list
        .iter()
        .enumerate()
        .map(|(i, &t)| (t, (COLORS[i % COLORS.len()], BG_COLORS[i % BG_COLORS.len()])))
        .collect();

    // ── Layout constants ──
    let w: f64 = 1200.0;
    let pad_t: f64 = 60.0;
    let pad_b: f64 = 40.0;
    let gap: f64 = 12.0;
    let card_w: f64 = 160.0;
    let card_h: f64 = 52.0;
    let topic_w: f64 = 150.0;
    let topic_h: f64 = 56.0;
    let col_l: f64 = w * 0.15;
    let col_m: f64 = w * 0.50;
    let col_r: f64 = w * 0.85;

    let producers: Vec<(&str, &str)> = producer_ids.iter().map(|(&id, &l)| (id, l)).collect();
    let consumers: Vec<(&str, &str)> = consumer_ids.iter().map(|(&id, &l)| (id, l)).collect();

    let max_col = *[producers.len(), topic_list.len(), consumers.len()]
        .iter()
        .max()
        .unwrap_or(&1)
        .max(&1);
    let h = pad_t + pad_b + (max_col as f64) * (card_h + gap);

    // Position helper: center items vertically in the available space
    fn spread(count: usize, cx: f64, item_w: f64, item_h: f64, gap: f64, total_h: f64, pad_t: f64) -> Vec<(f64, f64, f64, f64)> {
        // Returns (x, y, w, h) for each item
        let total = count as f64 * item_h + (count as f64 - 1.0).max(0.0) * gap;
        let start_y = pad_t + ((total_h - pad_t - 40.0) - total).max(0.0) / 2.0;
        (0..count)
            .map(|i| {
                let x = cx - item_w / 2.0;
                let y = start_y + i as f64 * (item_h + gap);
                (x, y, item_w, item_h)
            })
            .collect()
    }

    let prod_pos = spread(producers.len(), col_l, card_w, card_h, gap, h, pad_t);
    let topic_pos = spread(topic_list.len(), col_m, topic_w, topic_h, gap, h, pad_t);
    let cons_pos = spread(consumers.len(), col_r, card_w, card_h, gap, h, pad_t);

    // Build position lookup by ID
    let mut pos_map: BTreeMap<&str, (f64, f64, f64, f64)> = BTreeMap::new();
    for (i, &(id, _)) in producers.iter().enumerate() {
        pos_map.insert(id, prod_pos[i]);
    }
    for (i, &topic) in topic_list.iter().enumerate() {
        pos_map.insert(topic, topic_pos[i]);
    }
    for (i, &(id, _)) in consumers.iter().enumerate() {
        pos_map.insert(id, cons_pos[i]);
    }

    // ── Build SVG ──
    let mut svg = String::with_capacity(8192);
    let _ = writeln!(svg, r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" style="background:#0a0a1a">"##, w=w, h=h);

    // Defs: glow filter + fonts
    let _ = writeln!(svg, r##"<defs>
  <filter id="gl"><feGaussianBlur stdDeviation="3" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
  <style>text {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }}</style>
</defs>"##);

    // Title + timestamp
    let _ = writeln!(svg, r##"<text x="{}" y="30" fill="#e2e8f0" font-size="16" font-weight="600" text-anchor="middle">KafkaWorkflow — Topology</text>"##, w / 2.0);
    let _ = writeln!(svg, r##"<text x="{}" y="46" fill="#52525b" font-size="10" text-anchor="middle">{}</text>"##,
        w / 2.0, Utc::now().format("%Y-%m-%d %H:%M:%S UTC"));

    // Column headers
    for &(cx, label) in &[(col_l, "PRODUCERS"), (col_m, "TOPICS"), (col_r, "CONSUMERS")] {
        let _ = writeln!(svg, r##"<text x="{cx}" y="{y}" fill="#334155" font-size="11" font-weight="600" letter-spacing="1.5" text-anchor="middle">{label}</text>"##,
            cx=cx, y=pad_t - 10.0, label=label);
    }

    // ── Port allocation for edge endpoints ──
    let mut port_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut port_indices: BTreeMap<String, usize> = BTreeMap::new();
    for edge in &topology.edges {
        match edge.direction {
            FlowDirection::Produce => {
                let topic = edge.target.strip_prefix("topic:").unwrap_or(&edge.target);
                *port_counts.entry(format!("{}R", edge.source)).or_default() += 1;
                *port_counts.entry(format!("{}L", topic)).or_default() += 1;
            }
            FlowDirection::Consume => {
                let topic = edge.source.strip_prefix("topic:").unwrap_or(&edge.source);
                *port_counts.entry(format!("{}R", topic)).or_default() += 1;
                *port_counts.entry(format!("{}L", edge.target)).or_default() += 1;
            }
        }
    }

    let mut get_port = |node_key: &str, side: &str, node_h: f64| -> f64 {
        let k = format!("{}{}", node_key, side);
        let idx = port_indices.entry(k.clone()).or_insert(0);
        *idx += 1;
        let count = port_counts.get(&k).copied().unwrap_or(1);
        node_h * (*idx as f64) / (count as f64 + 1.0)
    };

    // ── Draw edges (Bézier curves) ──
    let _ = writeln!(svg, r##"<g opacity="0.85">"##);
    for edge in &topology.edges {
        let rate = edge.metrics.messages_per_sec;
        let lag = edge.metrics.lag;

        match edge.direction {
            FlowDirection::Produce => {
                let topic = edge.target.strip_prefix("topic:").unwrap_or(&edge.target);
                let (color, _) = topic_color.get(topic).copied().unwrap_or(("#64748b", "#111"));
                let from = pos_map.get(edge.source.as_str());
                let to = pos_map.get(topic);
                if let (Some(&(fx, fy, fw, fh)), Some(&(tx, ty, _tw, th))) = (from, to) {
                    let py1 = get_port(&edge.source, "R", fh);
                    let py2 = get_port(topic, "L", th);
                    let x1 = fx + fw;
                    let y1 = fy + py1;
                    let x2 = tx;
                    let y2 = ty + py2;
                    let pull = (x2 - x1) * 0.45;
                    let sw = 1.5 + 2.5 * (1.0 + rate / 200.0).ln().min(4.0);

                    // Glow
                    let _ = writeln!(svg, r##"<path d="M{x1},{y1} C{cx1},{y1} {cx2},{y2} {x2},{y2}" fill="none" stroke="{c}" stroke-width="{sw2}" stroke-opacity="0.08" filter="url(#gl)"/>"##,
                        x1=x1, y1=y1, cx1=x1+pull, cx2=x2-pull, x2=x2, y2=y2, c=color, sw2=sw+4.0);
                    // Line
                    let _ = writeln!(svg, r##"<path d="M{x1},{y1} C{cx1},{y1} {cx2},{y2} {x2},{y2}" fill="none" stroke="{c}" stroke-width="{sw}" stroke-opacity="0.4" stroke-dasharray="{d1} {d2}"/>"##,
                        x1=x1, y1=y1, cx1=x1+pull, cx2=x2-pull, x2=x2, y2=y2, c=color, sw=sw, d1=(sw*3.0).round(), d2=(sw*2.0).round());
                    // Dots
                    let dr = sw.min(3.5) * 0.7;
                    let _ = writeln!(svg, r##"<circle cx="{}" cy="{}" r="{:.1}" fill="{}" opacity="0.6"/>"##, x1, y1, dr, color);
                    let _ = writeln!(svg, r##"<circle cx="{}" cy="{}" r="{:.1}" fill="{}" opacity="0.6"/>"##, x2, y2, dr, color);
                    // Rate label
                    let mx = (x1 + x2) / 2.0;
                    let my = (y1 + y2) / 2.0;
                    let rate_str = format_rate_short(rate);
                    let rlw = rate_str.len() as f64 * 6.5 + 14.0;
                    let _ = writeln!(svg, r##"<rect x="{}" y="{}" width="{:.0}" height="18" rx="9" fill="#0d0d20" opacity="0.9" stroke="{}" stroke-width="0.5" stroke-opacity="0.3"/>"##,
                        mx - rlw / 2.0, my - 9.0, rlw, color);
                    let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="9" font-weight="500" text-anchor="middle">{}/s</text>"##,
                        mx, my + 3.5, color, rate_str);
                }
            }
            FlowDirection::Consume => {
                let topic = edge.source.strip_prefix("topic:").unwrap_or(&edge.source);
                let (color, _) = topic_color.get(topic).copied().unwrap_or(("#64748b", "#111"));
                let from = pos_map.get(topic);
                let to = pos_map.get(edge.target.as_str());
                if let (Some(&(fx, fy, fw, fh)), Some(&(tx, ty, _tw, th))) = (from, to) {
                    let py1 = get_port(topic, "R", fh);
                    let py2 = get_port(&edge.target, "L", th);
                    let x1 = fx + fw;
                    let y1 = fy + py1;
                    let x2 = tx;
                    let y2 = ty + py2;
                    let pull = (x2 - x1) * 0.45;
                    let is_crit = lag.unwrap_or(0) > 1000;
                    let sw = 1.5 + 2.5 * (1.0 + rate / 200.0).ln().min(4.0);

                    // Glow
                    let _ = writeln!(svg, r##"<path d="M{x1},{y1} C{cx1},{y1} {cx2},{y2} {x2},{y2}" fill="none" stroke="{c}" stroke-width="{sw2}" stroke-opacity="0.08" filter="url(#gl)"/>"##,
                        x1=x1, y1=y1, cx1=x1+pull, cx2=x2-pull, x2=x2, y2=y2, c=color, sw2=sw+4.0);
                    // Line
                    let op = if is_crit { "0.7" } else { "0.4" };
                    let _ = writeln!(svg, r##"<path d="M{x1},{y1} C{cx1},{y1} {cx2},{y2} {x2},{y2}" fill="none" stroke="{c}" stroke-width="{sw}" stroke-opacity="{op}" stroke-dasharray="{d1} {d2}"/>"##,
                        x1=x1, y1=y1, cx1=x1+pull, cx2=x2-pull, x2=x2, y2=y2, c=color, sw=sw, op=op, d1=(sw*3.0).round(), d2=(sw*2.0).round());
                    // Dots
                    let dr = sw.min(3.5) * 0.7;
                    let _ = writeln!(svg, r##"<circle cx="{}" cy="{}" r="{:.1}" fill="{}" opacity="0.6"/>"##, x1, y1, dr, color);
                    let _ = writeln!(svg, r##"<circle cx="{}" cy="{}" r="{:.1}" fill="{}" opacity="0.6"/>"##, x2, y2, dr, color);
                    // Rate label
                    let mx = (x1 + x2) / 2.0;
                    let my = (y1 + y2) / 2.0;
                    let rate_str = format_rate_short(rate);
                    let rlw = rate_str.len() as f64 * 6.5 + 14.0;
                    let bg = if is_crit { "#450a0a" } else { "#0d0d20" };
                    let fc = if is_crit { "#fca5a5" } else { color };
                    let _ = writeln!(svg, r##"<rect x="{}" y="{}" width="{:.0}" height="18" rx="9" fill="{}" opacity="0.9" stroke="{}" stroke-width="0.5" stroke-opacity="0.3"/>"##,
                        mx - rlw / 2.0, my - 9.0, rlw, bg, color);
                    let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="9" font-weight="500" text-anchor="middle">{}/s</text>"##,
                        mx, my + 3.5, fc, rate_str);
                    // Lag badge
                    if let Some(lag_val) = lag {
                        if lag_val > 0 {
                            let ls = format_lag(lag_val);
                            let llw = ls.len() as f64 * 5.8 + 10.0;
                            let lx = mx + rlw / 2.0 + llw / 2.0 + 4.0;
                            let (lc, lb) = lag_colors(lag_val);
                            let _ = writeln!(svg, r##"<rect x="{}" y="{}" width="{:.0}" height="16" rx="8" fill="{}"/>"##,
                                lx - llw / 2.0, my - 8.0, llw, lb);
                            let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="8" font-weight="600" text-anchor="middle">{}</text>"##,
                                lx, my + 3.5, lc, ls);
                        }
                    }
                }
            }
        }
    }
    let _ = writeln!(svg, "</g>");

    // ── Draw producer cards ──
    for (i, &(id, label)) in producers.iter().enumerate() {
        let (x, y, cw, ch) = prod_pos[i];
        let is_auto = auto_map.get(id).copied().unwrap_or(false);
        let stroke = if is_auto { "#78716c" } else { "#3b82f6" };
        let dash = if is_auto { r##" stroke-dasharray="6 4""## } else { "" };
        let name_fill = if is_auto { "#a8a29e" } else { "#e2e8f0" };

        // Card
        let _ = writeln!(svg, r##"<rect x="{x}" y="{y}" width="{cw}" height="{ch}" rx="8" fill="#111127" stroke="{stroke}" stroke-width="1" stroke-opacity="0.5"{dash}/>"##,
            x=x, y=y, cw=cw, ch=ch, stroke=stroke, dash=dash);

        // Role badge
        let badge = if is_auto { "P" } else { "P" };
        let (badge_bg, badge_fg) = if is_auto { ("#451a03", "#fbbf24") } else { ("#0c1a2e", "#60a5fa") };
        let bw = 22.0;
        let _ = writeln!(svg, r##"<rect x="{}" y="{}" width="{}" height="14" rx="7" fill="{}"/>"##,
            x + cw - bw - 4.0, y + 5.0, bw, badge_bg);
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="9" font-weight="700" text-anchor="middle">{}</text>"##,
            x + cw - bw / 2.0 - 4.0, y + 14.5, badge_fg, badge);

        // Name (truncated)
        let max_chars = ((cw - 40.0) / 7.0) as usize;
        let tname = truncate_str(label, max_chars);
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="11" font-weight="500">{}</text>"##,
            x + 12.0, y + 18.0, name_fill, escape_xml(&tname));

        // Rate
        let produce_rate: f64 = topology.edges.iter()
            .filter(|e| e.source == id && e.direction == FlowDirection::Produce)
            .map(|e| e.metrics.messages_per_sec)
            .sum();
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="13" font-weight="600">{}</text>"##,
            x + 12.0, y + 38.0, stroke, format_rate_short(produce_rate));
        let rate_w = format_rate_short(produce_rate).len() as f64 * 8.0;
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="#52525b" font-size="8">msg/s out</text>"##,
            x + 12.0 + rate_w + 4.0, y + 38.0);
    }

    // ── Draw topic nodes ──
    for (i, &topic) in topic_list.iter().enumerate() {
        let (x, y, tw, th) = topic_pos[i];
        let (color, bg) = topic_color.get(topic).copied().unwrap_or(("#64748b", "#111"));
        let meta = topology.nodes.iter()
            .find(|n| n.id == format!("topic:{}", topic))
            .map(|n| &n.metadata);
        let partitions = meta.and_then(|m| m.partitions).unwrap_or(0);
        let replication = meta.and_then(|m| m.replication).unwrap_or(0);

        // Glow
        let _ = writeln!(svg, r##"<rect x="{}" y="{}" width="{}" height="{}" rx="12" fill="none" stroke="{}" stroke-width="0.8" stroke-opacity="0.1" filter="url(#gl)"/>"##,
            x - 2.0, y - 2.0, tw + 4.0, th + 4.0, color);
        // Background
        let _ = writeln!(svg, r##"<rect x="{x}" y="{y}" width="{tw}" height="{th}" rx="10" fill="{bg}" stroke="{c}" stroke-width="1.2"/>"##,
            x=x, y=y, tw=tw, th=th, bg=bg, c=color);
        // Left stripe
        let _ = writeln!(svg, r##"<rect x="{}" y="{}" width="4" height="{}" rx="2" fill="{}" opacity="0.45"/>"##,
            x, y + 10.0, th - 20.0, color);

        // Name
        let max_chars = ((tw - 14.0) / 7.5) as usize;
        let tname = truncate_str(topic, max_chars);
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="12" font-weight="600" text-anchor="middle">{}</text>"##,
            x + tw / 2.0, y + 20.0, color, escape_xml(&tname));

        // Info line
        let mut info = format!("{} partitions", partitions);
        if replication > 0 {
            info += &format!(" · RF {}", replication);
        }
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="8" opacity="0.45" text-anchor="middle">{}</text>"##,
            x + tw / 2.0, y + 33.0, color, info);

        // Topic rate
        let topic_rate: f64 = topology.edges.iter()
            .filter(|e| e.direction == FlowDirection::Produce && e.target == format!("topic:{}", topic))
            .map(|e| e.metrics.messages_per_sec)
            .sum();
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="12" font-weight="600" text-anchor="middle">{} msg/s</text>"##,
            x + tw / 2.0, y + 48.0, color, format_rate_short(topic_rate));
    }

    // ── Draw consumer cards ──
    for (i, &(id, label)) in consumers.iter().enumerate() {
        let (x, y, cw, ch) = cons_pos[i];
        let total_lag: u64 = topology.edges.iter()
            .filter(|e| e.target == id && e.direction == FlowDirection::Consume)
            .filter_map(|e| e.metrics.lag)
            .sum();
        let is_crit = total_lag > 1000;
        let stroke = if is_crit { "#7f1d1d" } else { "#22c55e" };

        // Card
        let _ = writeln!(svg, r##"<rect x="{x}" y="{y}" width="{cw}" height="{ch}" rx="8" fill="#111127" stroke="{stroke}" stroke-width="1" stroke-opacity="{op}"/>"##,
            x=x, y=y, cw=cw, ch=ch, stroke=stroke, op=if is_crit { "0.7" } else { "0.4" });

        // Role badge
        let (badge_bg, badge_fg) = ("#052e16", "#6ee7b7");
        let bw = 22.0;
        let _ = writeln!(svg, r##"<rect x="{}" y="{}" width="{}" height="14" rx="7" fill="{}"/>"##,
            x + cw - bw - 4.0, y + 5.0, bw, badge_bg);
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="9" font-weight="600" text-anchor="middle">C</text>"##,
            x + cw - bw / 2.0 - 4.0, y + 14.5, badge_fg);

        // Name
        let max_chars = ((cw - 40.0) / 7.0) as usize;
        let tname = truncate_str(label, max_chars);
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="#e2e8f0" font-size="11" font-weight="500">{}</text>"##,
            x + 12.0, y + 18.0, escape_xml(&tname));

        // Rate
        let consume_rate: f64 = topology.edges.iter()
            .filter(|e| e.target == id && e.direction == FlowDirection::Consume)
            .map(|e| e.metrics.messages_per_sec)
            .sum();
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="13" font-weight="600">{}</text>"##,
            x + 12.0, y + 38.0, stroke, format_rate_short(consume_rate));
        let rate_w = format_rate_short(consume_rate).len() as f64 * 8.0;
        let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="#52525b" font-size="8">msg/s in</text>"##,
            x + 12.0 + rate_w + 4.0, y + 38.0);

        // Lag badge
        if total_lag > 0 {
            let ls = format_lag(total_lag);
            let llw = ls.len() as f64 * 6.0 + 12.0;
            let (lc, lb) = lag_colors(total_lag);
            let _ = writeln!(svg, r##"<rect x="{}" y="{}" width="{:.0}" height="14" rx="7" fill="{}"/>"##,
                x + cw - llw - 8.0, y + ch - 18.0, llw, lb);
            let _ = writeln!(svg, r##"<text x="{}" y="{}" fill="{}" font-size="8" font-weight="600" text-anchor="middle">{}</text>"##,
                x + cw - llw / 2.0 - 8.0, y + ch - 8.0, lc, ls);
        }
    }

    let _ = writeln!(svg, "</svg>");

    if let Err(e) = std::fs::write("topology.svg", &svg) {
        warn!("Failed to write topology.svg: {}", e);
    }
}

// ── SVG helper functions ──

fn format_rate_short(rate: f64) -> String {
    if rate >= 1_000_000.0 {
        format!("{:.1}M", rate / 1_000_000.0)
    } else if rate >= 1_000.0 {
        format!("{:.1}k", rate / 1_000.0)
    } else {
        format!("{:.0}", rate)
    }
}

fn format_lag(lag: u64) -> String {
    if lag >= 1_000_000 {
        format!("{:.1}M lag", lag as f64 / 1_000_000.0)
    } else if lag >= 1_000 {
        format!("{:.1}k lag", lag as f64 / 1_000.0)
    } else {
        format!("{} lag", lag)
    }
}

fn lag_colors(lag: u64) -> (&'static str, &'static str) {
    // (foreground, background)
    if lag > 10_000 { ("#fca5a5", "#450a0a") }
    else if lag > 1_000 { ("#fdba74", "#431407") }
    else { ("#fde68a", "#422006") }
}

fn truncate_str(s: &str, max: usize) -> String {
    if s.len() <= max { return s.to_string(); }
    if max <= 2 { return format!("{}…", s.chars().next().unwrap_or('?')); }
    let mut t: String = s.chars().take(max - 1).collect();
    t.push('…');
    t
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

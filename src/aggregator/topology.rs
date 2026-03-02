use crate::aggregator::identity;
use crate::models::{
    AppMappingConfig, EdgeMetrics, FlowDirection, JmxMetrics, KafkaSnapshot,
    NodeKind, NodeMetadata, TopologyEdge, TopologyGraph, TopologyNode,
};

use std::collections::{HashMap, HashSet};

/// Resolved application info accumulated during graph construction.
#[derive(Debug, Default)]
struct AppAccumulator {
    label: String,
    hosts: HashSet<String>,
    client_ids: HashSet<String>,
    consumer_groups: HashSet<String>,
    produce_topics: HashMap<String, EdgeMetrics>,
    consume_topics: HashMap<String, EdgeMetrics>,
    team: Option<String>,
    color: Option<String>,
}

/// Build the full topology graph from collected data sources.
///
/// Steps:
///   1. Create Topic nodes from KafkaSnapshot metadata + JMX rates.
///   2. Create App nodes from consumer groups + JMX producer metrics.
///   3. Create produce edges (App -> Topic) from JMX producer rates.
///   4. Create consume edges (Topic -> App) from consumer group assignments.
///   5. Compute aggregate per-app rates.
pub fn build_topology(
    kafka_snapshot: &KafkaSnapshot,
    jmx_metrics: &JmxMetrics,
    app_mappings: &AppMappingConfig,
) -> TopologyGraph {
    let mut nodes: Vec<TopologyNode> = Vec::new();
    let mut edges: Vec<TopologyEdge> = Vec::new();
    let mut apps: HashMap<String, AppAccumulator> = HashMap::new();

    // --- 1. Topic nodes ---
    for topic in &kafka_snapshot.topics {
        let topic_rates = jmx_metrics.topic_rates.get(&topic.name);
        nodes.push(TopologyNode {
            id: format!("topic:{}", topic.name),
            kind: NodeKind::Topic,
            label: topic.name.clone(),
            metadata: NodeMetadata {
                partitions: Some(topic.partitions),
                replication: Some(topic.replication_factor),
                messages_in_sec: topic_rates.map(|r| r.messages_in_per_sec),
                bytes_in_sec: topic_rates.map(|r| r.bytes_in_per_sec),
                bytes_out_sec: topic_rates.map(|r| r.bytes_out_per_sec),
                ..Default::default()
            },
        });
    }

    // Build a set of known topic names for cross-referencing
    let known_topics: HashSet<&str> = kafka_snapshot
        .topics
        .iter()
        .map(|t| t.name.as_str())
        .collect();

    // --- 2. Consumer-side: discover apps from consumer groups ---
    for group in &kafka_snapshot.consumer_groups {
        for member in &group.members {
            let app_name = identity::resolve_app_name(
                Some(&member.client_id),
                Some(&group.group_id),
                None, // no principal available from AdminClient
                app_mappings,
            );
            let app_id = app_name_to_id(&app_name);

            let app = apps.entry(app_id.clone()).or_insert_with(|| AppAccumulator {
                label: app_name.clone(),
                ..Default::default()
            });

            app.client_ids.insert(member.client_id.clone());
            app.hosts.insert(member.host.clone());
            app.consumer_groups.insert(group.group_id.clone());

            // Add consume edges from assigned topics
            for assignment in &member.assignments {
                if known_topics.contains(assignment.topic.as_str()) {
                    let edge_key = assignment.topic.clone();

                    let edge = app.consume_topics.entry(edge_key).or_insert_with(|| {
                        EdgeMetrics::default()
                    });
                    edge.partitions.push(assignment.partition);
                }
            }

            // Also add consume edges from lag data (which may cover more topics
            // than explicit partition assignments when using cooperative rebalancing)
            for (topic, partition_lags) in &group.topic_lags {
                if known_topics.contains(topic.as_str()) {
                    let edge = app.consume_topics.entry(topic.clone()).or_default();
                    let total_lag: u64 = partition_lags.values().sum();
                    edge.lag = Some(total_lag);
                    for &partition in partition_lags.keys() {
                        if !edge.partitions.contains(&partition) {
                            edge.partitions.push(partition);
                        }
                    }
                }
            }

            // Resolve produce_topics from mappings — lets us build App→Topic edges
            // even without per-topic JMX producer metrics.
            let produce_topics = identity::resolve_produce_topics(
                Some(&member.client_id),
                Some(&group.group_id),
                None,
                app_mappings,
            );
            for topic in produce_topics {
                if known_topics.contains(topic.as_str()) {
                    app.produce_topics.entry(topic).or_default();
                }
            }
        }
    }

    // --- 3. Producer-side: discover apps from JMX producer metrics ---
    for (client_id, rate) in &jmx_metrics.producer_rates {
        let app_name = identity::resolve_app_name(
            Some(client_id),
            None,
            None,
            app_mappings,
        );
        let app_id = app_name_to_id(&app_name);

        let app = apps.entry(app_id.clone()).or_insert_with(|| AppAccumulator {
            label: app_name.clone(),
            ..Default::default()
        });

        app.client_ids.insert(client_id.clone());

        // Attribute JMX per-client produce rate across declared produce_topics.
        // If no topics declared, we still record the app for aggregate metrics.
        let produce_topics = identity::resolve_produce_topics(
            Some(client_id),
            None,
            None,
            app_mappings,
        );
        let topic_count = produce_topics.len().max(1) as f64;
        for topic in produce_topics {
            if known_topics.contains(topic.as_str()) {
                let edge = app.produce_topics.entry(topic).or_default();
                edge.messages_per_sec += rate.messages_per_sec / topic_count;
                edge.bytes_per_sec += rate.bytes_per_sec / topic_count;
            }
        }
    }

    // Resolve team/color from identity mappings for each app
    for (_id, app) in &mut apps {
        if let Some(first_client_id) = app.client_ids.iter().next() {
            let first_group_id = app.consumer_groups.iter().next();
            identity::resolve_app_metadata(
                Some(first_client_id),
                first_group_id.map(|s| s.as_str()),
                None,
                app_mappings,
                &mut app.team,
                &mut app.color,
            );

            // Also resolve produce_topics for apps that were only discovered
            // via JMX (no consumer group) and don't yet have produce_topics set.
            if app.produce_topics.is_empty() {
                let produce_topics = identity::resolve_produce_topics(
                    Some(first_client_id),
                    first_group_id.map(|s| s.as_str()),
                    None,
                    app_mappings,
                );
                for topic in produce_topics {
                    if known_topics.contains(topic.as_str()) {
                        app.produce_topics.entry(topic).or_default();
                    }
                }
            }
        }
    }

    // --- 4. Discover pure-producer apps from mapping config ---
    //
    // Apps that only produce (no consumer group, no JMX quota metrics) won't
    // be found by steps 2–3. Walk the mapping file for any app that declares
    // produce_topics targeting known topics but hasn't been discovered yet.
    for mapping in &app_mappings.mappings {
        if mapping.application.produce_topics.is_empty() {
            continue;
        }

        let app_id = app_name_to_id(&mapping.application.name);
        if apps.contains_key(&app_id) {
            continue; // already discovered via consumer group or JMX
        }

        // Check if any declared produce_topics exist in the cluster
        let has_known_topic = mapping
            .application
            .produce_topics
            .iter()
            .any(|t| known_topics.contains(t.as_str()));

        if !has_known_topic {
            continue;
        }

        let app = apps.entry(app_id).or_insert_with(|| AppAccumulator {
            label: mapping.application.name.clone(),
            team: mapping.application.team.clone(),
            color: mapping.application.color.clone(),
            ..Default::default()
        });

        for topic in &mapping.application.produce_topics {
            if known_topics.contains(topic.as_str()) {
                app.produce_topics.entry(topic.clone()).or_default();
            }
        }
    }

    // --- 5. Build app nodes + edges ---
    for (app_id, app) in &apps {
        // Compute aggregate rates
        let total_produce_rate: f64 = app
            .client_ids
            .iter()
            .filter_map(|cid| jmx_metrics.producer_rates.get(cid.as_str()))
            .map(|r| r.messages_per_sec)
            .sum();

        let total_consume_rate: f64 = app
            .client_ids
            .iter()
            .filter_map(|cid| jmx_metrics.consumer_rates.get(cid.as_str()))
            .map(|r| r.messages_per_sec)
            .sum();

        nodes.push(TopologyNode {
            id: format!("app:{}", app_id),
            kind: NodeKind::App,
            label: app.label.clone(),
            metadata: NodeMetadata {
                hosts: app.hosts.iter().cloned().collect(),
                client_ids: app.client_ids.iter().cloned().collect(),
                consumer_groups: app.consumer_groups.iter().cloned().collect(),
                total_produce_rate: if total_produce_rate > 0.0 {
                    Some(total_produce_rate)
                } else {
                    None
                },
                total_consume_rate: if total_consume_rate > 0.0 {
                    Some(total_consume_rate)
                } else {
                    None
                },
                team: app.team.clone(),
                color: app.color.clone(),
                ..Default::default()
            },
        });

        // Produce edges: App -> Topic
        for (topic, metrics) in &app.produce_topics {
            edges.push(TopologyEdge {
                source: format!("app:{}", app_id),
                target: format!("topic:{}", topic),
                direction: FlowDirection::Produce,
                metrics: metrics.clone(),
            });
        }

        // Consume edges: Topic -> App
        for (topic, metrics) in &app.consume_topics {
            let mut edge_metrics = metrics.clone();

            // Enrich with consumer fetch rate from JMX if available
            let consume_rate: f64 = app
                .client_ids
                .iter()
                .filter_map(|cid| jmx_metrics.consumer_rates.get(cid.as_str()))
                .map(|r| r.messages_per_sec)
                .sum();
            if consume_rate > 0.0 {
                // Distribute evenly across consumed topics (approximation)
                let topic_count = app.consume_topics.len().max(1) as f64;
                edge_metrics.messages_per_sec = consume_rate / topic_count;
            }

            edges.push(TopologyEdge {
                source: format!("topic:{}", topic),
                target: format!("app:{}", app_id),
                direction: FlowDirection::Consume,
                metrics: edge_metrics,
            });
        }
    }

    TopologyGraph { nodes, edges }
}

/// Convert an application display name to a stable node ID.
fn app_name_to_id(name: &str) -> String {
    name.to_lowercase()
        .replace(' ', "-")
        .replace(|c: char| !c.is_alphanumeric() && c != '-', "")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{ConsumerGroupInfo, GroupMember, TopicInfo, TopicPartition};

    fn make_snapshot() -> KafkaSnapshot {
        KafkaSnapshot {
            topics: vec![
                TopicInfo {
                    name: "orders".to_string(),
                    partitions: 12,
                    replication_factor: 3,
                },
                TopicInfo {
                    name: "payments".to_string(),
                    partitions: 6,
                    replication_factor: 3,
                },
            ],
            consumer_groups: vec![ConsumerGroupInfo {
                group_id: "order-consumer-group".to_string(),
                members: vec![GroupMember {
                    client_id: "order-svc-001".to_string(),
                    host: "10.0.1.5".to_string(),
                    assignments: vec![TopicPartition {
                        topic: "orders".to_string(),
                        partition: 0,
                    }],
                }],
                topic_lags: {
                    let mut lags = HashMap::new();
                    let mut partition_lags = HashMap::new();
                    partition_lags.insert(0, 5);
                    partition_lags.insert(1, 3);
                    lags.insert("orders".to_string(), partition_lags);
                    lags
                },
            }],
        }
    }

    #[test]
    fn test_build_topology_creates_topic_nodes() {
        let snapshot = make_snapshot();
        let jmx = JmxMetrics::default();
        let mappings = AppMappingConfig::default();

        let graph = build_topology(&snapshot, &jmx, &mappings);

        let topic_nodes: Vec<_> = graph
            .nodes
            .iter()
            .filter(|n| n.kind == NodeKind::Topic)
            .collect();
        assert_eq!(topic_nodes.len(), 2);
        assert!(topic_nodes.iter().any(|n| n.label == "orders"));
        assert!(topic_nodes.iter().any(|n| n.label == "payments"));
    }

    #[test]
    fn test_build_topology_creates_app_nodes_from_consumers() {
        let snapshot = make_snapshot();
        let jmx = JmxMetrics::default();
        let mappings = AppMappingConfig::default();

        let graph = build_topology(&snapshot, &jmx, &mappings);

        let app_nodes: Vec<_> = graph
            .nodes
            .iter()
            .filter(|n| n.kind == NodeKind::App)
            .collect();
        assert!(!app_nodes.is_empty());
    }

    #[test]
    fn test_build_topology_creates_consume_edges() {
        let snapshot = make_snapshot();
        let jmx = JmxMetrics::default();
        let mappings = AppMappingConfig::default();

        let graph = build_topology(&snapshot, &jmx, &mappings);

        let consume_edges: Vec<_> = graph
            .edges
            .iter()
            .filter(|e| e.direction == FlowDirection::Consume)
            .collect();
        assert!(!consume_edges.is_empty());
    }

    #[test]
    fn test_build_topology_lag_on_consume_edges() {
        let snapshot = make_snapshot();
        let jmx = JmxMetrics::default();
        let mappings = AppMappingConfig::default();

        let graph = build_topology(&snapshot, &jmx, &mappings);

        let orders_consume: Vec<_> = graph
            .edges
            .iter()
            .filter(|e| e.source.contains("orders") && e.direction == FlowDirection::Consume)
            .collect();

        assert!(!orders_consume.is_empty());
        // Lag should be sum of partition lags (5 + 3 = 8)
        assert_eq!(orders_consume[0].metrics.lag, Some(8));
    }

    #[test]
    fn test_app_name_to_id() {
        assert_eq!(app_name_to_id("Order Service"), "order-service");
        assert_eq!(app_name_to_id("my_app (v2)"), "myapp-v2");
    }

    #[test]
    fn test_empty_snapshot_produces_empty_graph() {
        let snapshot = KafkaSnapshot::default();
        let jmx = JmxMetrics::default();
        let mappings = AppMappingConfig::default();

        let graph = build_topology(&snapshot, &jmx, &mappings);
        assert!(graph.nodes.is_empty());
        assert!(graph.edges.is_empty());
    }
}

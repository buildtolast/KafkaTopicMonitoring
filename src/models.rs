use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Core topology graph
// ---------------------------------------------------------------------------

/// Top-level dashboard state shared across the application.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardState {
    pub topology: TopologyGraph,
    pub last_updated: Option<DateTime<Utc>>,
}

impl Default for DashboardState {
    fn default() -> Self {
        Self {
            topology: TopologyGraph::default(),
            last_updated: None,
        }
    }
}

/// Directed graph of applications and topics with throughput edges.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TopologyGraph {
    pub nodes: Vec<TopologyNode>,
    pub edges: Vec<TopologyEdge>,
}

/// A node in the topology: either an application or a Kafka topic.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologyNode {
    pub id: String,
    pub kind: NodeKind,
    pub label: String,
    pub metadata: NodeMetadata,
}

/// Discriminant for node type — determines visual shape and color.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeKind {
    App,
    Topic,
}

/// Metadata attached to a topology node.
///
/// Fields are optional because app nodes carry different data from topic nodes.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeMetadata {
    // Topic-specific fields
    /// Number of partitions (topic nodes).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partitions: Option<u32>,

    /// Replication factor (topic nodes).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replication: Option<u32>,

    /// Aggregate messages-in rate for the topic (msg/s).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub messages_in_sec: Option<f64>,

    /// Aggregate bytes-in rate for the topic (bytes/s).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_in_sec: Option<f64>,

    /// Aggregate bytes-out rate for the topic (bytes/s).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_out_sec: Option<f64>,

    // App-specific fields
    /// Host addresses where the application is running.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hosts: Vec<String>,

    /// Kafka client IDs associated with this application.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub client_ids: Vec<String>,

    /// Consumer groups this application belongs to.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumer_groups: Vec<String>,

    /// Aggregate produce rate across all topics (msg/s).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_produce_rate: Option<f64>,

    /// Aggregate consume rate across all topics (msg/s).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_consume_rate: Option<f64>,

    /// Team owning this application (from app-mappings.yaml).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team: Option<String>,

    /// Optional display color override (from app-mappings.yaml).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub color: Option<String>,

    /// Whether this node was auto-detected (not from config).
    /// Used by the frontend to render placeholder styling (dashed border, hint text).
    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_detected: bool,
}

/// Serde helper: skip serializing `false` booleans.
fn is_false(v: &bool) -> bool {
    !v
}

/// A directed edge in the topology graph: produce or consume flow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologyEdge {
    /// Source node ID (app for produce, topic for consume).
    pub source: String,
    /// Target node ID (topic for produce, app for consume).
    pub target: String,
    /// Direction of data flow.
    pub direction: FlowDirection,
    /// Throughput and lag metrics for this edge.
    pub metrics: EdgeMetrics,
}

/// Direction of an edge in the topology.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FlowDirection {
    Produce,
    Consume,
}

/// Throughput and lag metrics for a single edge.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EdgeMetrics {
    /// Messages per second on this edge.
    pub messages_per_sec: f64,
    /// Bytes per second on this edge.
    pub bytes_per_sec: f64,
    /// Consumer lag (only present on consume edges).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lag: Option<u64>,
    /// Partitions covered by this edge.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partitions: Vec<u32>,
}

// ---------------------------------------------------------------------------
// WebSocket protocol messages
// ---------------------------------------------------------------------------

/// Server-to-client WebSocket messages.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsMessage {
    /// Full topology snapshot (sent on connect + periodically).
    TopologySnapshot {
        timestamp: DateTime<Utc>,
        graph: TopologyGraph,
    },

    /// Incremental metric update (sent every poll interval).
    MetricsUpdate {
        timestamp: DateTime<Utc>,
        edge_metrics: HashMap<String, EdgeMetrics>,
        node_metrics: HashMap<String, NodeMetricUpdate>,
    },

    /// Topology change: added/removed nodes and edges.
    TopologyDiff {
        timestamp: DateTime<Utc>,
        added_nodes: Vec<TopologyNode>,
        removed_nodes: Vec<String>,
        added_edges: Vec<TopologyEdge>,
        removed_edges: Vec<String>,
    },

    /// Live collector status — sent during collection so the UI can
    /// show progress instead of a frozen "Waiting for topology data…"
    CollectorStatus {
        /// Human-readable status message (e.g. "Fetching metadata…")
        message: String,
        /// Progress step number (1-based)
        step: u32,
        /// Total number of steps in this collection cycle
        total_steps: u32,
        /// Optional detail string (e.g. "42/120 topics") for sub-step progress
        #[serde(skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },

    /// Warnings from the collector (e.g. missing ACLs, authorization failures).
    /// Displayed as a banner in the UI so the user knows what to fix.
    CollectorWarnings {
        warnings: Vec<String>,
    },

    /// Early topic preview — sent after metadata fetch (before watermarks)
    /// so the UI can draw topic nodes in the center column while the rest
    /// of the topology is still being collected.
    TopicPreview {
        topics: Vec<TopicPreviewEntry>,
    },
}

/// Lightweight topic info sent in the `TopicPreview` message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicPreviewEntry {
    pub name: String,
    pub partitions: u32,
    pub replication_factor: u32,
}

/// Lightweight metric update for a single node.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeMetricUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_produce_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_consume_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub messages_in_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_in_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_out_sec: Option<f64>,
}

// ---------------------------------------------------------------------------
// Application identity mapping (config/app-mappings.yaml)
// ---------------------------------------------------------------------------

/// Root of the app-mappings.yaml file.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppMappingConfig {
    #[serde(default)]
    pub mappings: Vec<AppMapping>,
}

/// A single identity mapping rule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppMapping {
    /// Pattern matchers (glob or regex) for client_id, group_id, principal.
    pub patterns: MappingPatterns,
    /// Resolved application identity.
    pub application: AppIdentity,
}

/// Patterns to match against Kafka client metadata.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MappingPatterns {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
}

/// Resolved application identity from mapping rules.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppIdentity {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub color: Option<String>,
    /// Topics this application produces to (for building produce edges
    /// since producer identity cannot be discovered from AdminClient alone).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub produce_topics: Vec<String>,
}

// ---------------------------------------------------------------------------
// Collector intermediate types
// ---------------------------------------------------------------------------

/// Snapshot of Kafka cluster state from AdminClient.
#[derive(Debug, Clone, Default)]
pub struct KafkaSnapshot {
    pub topics: Vec<TopicInfo>,
    pub consumer_groups: Vec<ConsumerGroupInfo>,
    /// Per-topic throughput rates computed from watermark diffs between polls.
    pub topic_rates: HashMap<String, TopicRates>,
    /// Warnings collected during the poll (e.g. authorization failures).
    pub warnings: Vec<String>,
}

/// Metadata for a single Kafka topic.
#[derive(Debug, Clone)]
pub struct TopicInfo {
    pub name: String,
    pub partitions: u32,
    pub replication_factor: u32,
}

/// Metadata for a single consumer group.
#[derive(Debug, Clone)]
pub struct ConsumerGroupInfo {
    pub group_id: String,
    pub members: Vec<GroupMember>,
    /// Per-topic per-partition lag.
    pub topic_lags: HashMap<String, HashMap<u32, u64>>,
}

/// A member of a consumer group.
#[derive(Debug, Clone)]
pub struct GroupMember {
    pub client_id: String,
    pub host: String,
    pub assignments: Vec<TopicPartition>,
}

/// A topic-partition pair.
#[derive(Debug, Clone)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: u32,
}

/// Aggregate throughput rates for a topic (computed from watermark diffs).
#[derive(Debug, Clone, Default)]
pub struct TopicRates {
    pub messages_in_per_sec: f64,
    pub bytes_in_per_sec: f64,
    pub bytes_out_per_sec: f64,
}

// ---------------------------------------------------------------------------
// Broker connection API types
// ---------------------------------------------------------------------------

/// POST /api/broker request body.
#[derive(Debug, Deserialize)]
pub struct BrokerRequest {
    pub brokers: String,
    #[serde(default)]
    pub security_protocol: Option<String>,
    #[serde(default)]
    pub sasl_mechanism: Option<String>,
    #[serde(default)]
    pub sasl_username: Option<String>,
    #[serde(default)]
    pub sasl_password: Option<String>,
    /// Optional cluster name for per-cluster app-mappings resolution.
    #[serde(default)]
    pub cluster_name: Option<String>,
}

/// GET/POST /api/broker response body.
#[derive(Debug, Serialize)]
pub struct BrokerResponse {
    pub brokers: String,
    pub auth_configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub security_protocol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_name: Option<String>,
}

// ---------------------------------------------------------------------------
// Topic filter API types
// ---------------------------------------------------------------------------

/// POST /api/topics/filter request body.
#[derive(Debug, Deserialize)]
pub struct TopicFilterRequest {
    pub topics: Vec<String>,
    pub enabled: bool,
}

/// GET /api/topics/available response body.
#[derive(Debug, Serialize)]
pub struct AvailableTopicsResponse {
    pub available: Vec<String>,
    pub tracked: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dashboard_state_default() {
        let state = DashboardState::default();
        assert!(state.topology.nodes.is_empty());
        assert!(state.topology.edges.is_empty());
        assert!(state.last_updated.is_none());
    }

    #[test]
    fn test_ws_message_serialization() {
        let msg = WsMessage::TopologySnapshot {
            timestamp: Utc::now(),
            graph: TopologyGraph::default(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"type\":\"topology_snapshot\""));
    }

    #[test]
    fn test_node_kind_serde() {
        let app = NodeKind::App;
        let json = serde_json::to_string(&app).unwrap();
        assert_eq!(json, "\"app\"");

        let topic = NodeKind::Topic;
        let json = serde_json::to_string(&topic).unwrap();
        assert_eq!(json, "\"topic\"");
    }

    #[test]
    fn test_flow_direction_serde() {
        let produce = FlowDirection::Produce;
        let json = serde_json::to_string(&produce).unwrap();
        assert_eq!(json, "\"produce\"");
    }

    #[test]
    fn test_topology_node_roundtrip() {
        let node = TopologyNode {
            id: "order-service".to_string(),
            kind: NodeKind::App,
            label: "Order Service".to_string(),
            metadata: NodeMetadata {
                total_produce_rate: Some(1240.0),
                client_ids: vec!["order-svc-001".to_string()],
                ..Default::default()
            },
        };
        let json = serde_json::to_string(&node).unwrap();
        let back: TopologyNode = serde_json::from_str(&json).unwrap();
        assert_eq!(back.id, "order-service");
        assert_eq!(back.metadata.total_produce_rate, Some(1240.0));
    }

    #[test]
    fn test_app_mapping_yaml_parse() {
        let yaml = r##"
mappings:
  - patterns:
      client_id: "order-svc-*"
      group_id: "order-*"
    application:
      name: "Order Service"
      team: "commerce"
      color: "#3B82F6"
"##;
        let config: AppMappingConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.mappings.len(), 1);
        assert_eq!(config.mappings[0].application.name, "Order Service");
        assert_eq!(
            config.mappings[0].patterns.client_id.as_deref(),
            Some("order-svc-*")
        );
    }

    #[test]
    fn test_edge_metrics_default() {
        let m = EdgeMetrics::default();
        assert_eq!(m.messages_per_sec, 0.0);
        assert!(m.lag.is_none());
        assert!(m.partitions.is_empty());
    }

    #[test]
    fn test_metadata_skip_serializing_empty() {
        let meta = NodeMetadata::default();
        let json = serde_json::to_string(&meta).unwrap();
        // Empty vecs and None options should be omitted
        assert!(!json.contains("hosts"));
        assert!(!json.contains("partitions"));
    }

    #[test]
    fn test_broker_request_deserialize() {
        let json = r#"{"brokers":"broker:9092","security_protocol":"SASL_SSL","sasl_mechanism":"PLAIN","sasl_username":"key","sasl_password":"secret"}"#;
        let req: BrokerRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.brokers, "broker:9092");
        assert_eq!(req.security_protocol.as_deref(), Some("SASL_SSL"));
        assert_eq!(req.sasl_mechanism.as_deref(), Some("PLAIN"));
    }

    #[test]
    fn test_broker_request_minimal() {
        let json = r#"{"brokers":"localhost:9092"}"#;
        let req: BrokerRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.brokers, "localhost:9092");
        assert!(req.security_protocol.is_none());
        assert!(req.sasl_mechanism.is_none());
    }

    #[test]
    fn test_broker_response_serialize() {
        let resp = BrokerResponse {
            brokers: "broker:9092".to_string(),
            auth_configured: true,
            security_protocol: Some("SASL_SSL".to_string()),
            cluster_name: None,
        };
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains("\"auth_configured\":true"));
        assert!(json.contains("SASL_SSL"));
        // cluster_name=None should be omitted
        assert!(!json.contains("cluster_name"));
    }

    #[test]
    fn test_topic_filter_request_deserialize() {
        let json = r#"{"topics":["orders","users"],"enabled":true}"#;
        let req: TopicFilterRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.topics, vec!["orders", "users"]);
        assert!(req.enabled);
    }

    #[test]
    fn test_available_topics_response_serialize() {
        let resp = AvailableTopicsResponse {
            available: vec!["orders".into(), "users".into()],
            tracked: vec!["orders".into()],
        };
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains("\"available\""));
        assert!(json.contains("\"tracked\""));
    }
}

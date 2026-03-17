//! Integration tests for KafkaWorkflow REST API and frontend serving.
//!
//! These tests exercise the HTTP server with pre-populated state (no Kafka required).
//! They verify API responses, content types, frontend embedding, and error handling.

use actix_web::{test as actix_test, web, App};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use kafka_workflow::api;
use kafka_workflow::config::AppConfig;
use kafka_workflow::frontend;
use kafka_workflow::models::*;

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

/// Create a minimal AppConfig for testing (no Kafka connection needed).
fn test_config() -> AppConfig {
    AppConfig {
        kafka_bootstrap_servers: "localhost:9092".to_string(),
        kafka_security_protocol: "PLAINTEXT".to_string(),
        kafka_sasl_mechanism: None,
        kafka_username: None,
        kafka_password: None,
        app_mapping_file: "config/app-mappings.yaml".to_string(),
        app_mapping_dir: "config/clusters".to_string(),
        poll_interval_secs: 5,
        rolling_window_minutes: 30,
        server_host: "127.0.0.1".to_string(),
        server_port: 0,
        watermark_parallelism: 8,
        default_layout: "sankey".to_string(),
        log_level: "warn".to_string(),
    }
}

/// Create a sample topology graph for testing.
fn sample_topology() -> TopologyGraph {
    TopologyGraph {
        nodes: vec![
            TopologyNode {
                id: "topic:orders".to_string(),
                kind: NodeKind::Topic,
                label: "orders".to_string(),
                metadata: NodeMetadata {
                    partitions: Some(12),
                    replication: Some(3),
                    messages_in_sec: Some(1240.0),
                    bytes_in_sec: Some(524000.0),
                    bytes_out_sec: Some(1048000.0),
                    ..Default::default()
                },
            },
            TopologyNode {
                id: "topic:payments".to_string(),
                kind: NodeKind::Topic,
                label: "payments".to_string(),
                metadata: NodeMetadata {
                    partitions: Some(6),
                    replication: Some(3),
                    messages_in_sec: Some(200.0),
                    bytes_in_sec: Some(64000.0),
                    bytes_out_sec: Some(64000.0),
                    ..Default::default()
                },
            },
            TopologyNode {
                id: "app:order-service".to_string(),
                kind: NodeKind::App,
                label: "Order Service".to_string(),
                metadata: NodeMetadata {
                    hosts: vec!["10.0.1.5".to_string()],
                    client_ids: vec!["order-svc-001".to_string()],
                    consumer_groups: vec![],
                    total_produce_rate: Some(1240.0),
                    total_consume_rate: None,
                    team: Some("commerce".to_string()),
                    color: Some("#3B82F6".to_string()),
                    ..Default::default()
                },
            },
            TopologyNode {
                id: "app:payment-service".to_string(),
                kind: NodeKind::App,
                label: "Payment Service".to_string(),
                metadata: NodeMetadata {
                    hosts: vec!["10.0.2.1".to_string()],
                    client_ids: vec!["payment-svc-001".to_string()],
                    consumer_groups: vec!["payment-processor-group".to_string()],
                    total_produce_rate: Some(200.0),
                    total_consume_rate: Some(1240.0),
                    team: Some("fintech".to_string()),
                    color: Some("#8B5CF6".to_string()),
                    ..Default::default()
                },
            },
        ],
        edges: vec![
            TopologyEdge {
                source: "app:order-service".to_string(),
                target: "topic:orders".to_string(),
                direction: FlowDirection::Produce,
                metrics: EdgeMetrics {
                    messages_per_sec: 1240.0,
                    bytes_per_sec: 524000.0,
                    lag: None,
                    partitions: vec![0, 1, 2, 3, 4, 5],
                },
            },
            TopologyEdge {
                source: "topic:orders".to_string(),
                target: "app:payment-service".to_string(),
                direction: FlowDirection::Consume,
                metrics: EdgeMetrics {
                    messages_per_sec: 1240.0,
                    bytes_per_sec: 524000.0,
                    lag: Some(42),
                    partitions: vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
                },
            },
            TopologyEdge {
                source: "app:payment-service".to_string(),
                target: "topic:payments".to_string(),
                direction: FlowDirection::Produce,
                metrics: EdgeMetrics {
                    messages_per_sec: 200.0,
                    bytes_per_sec: 64000.0,
                    lag: None,
                    partitions: vec![0, 1, 2],
                },
            },
        ],
    }
}

/// Create shared state with sample topology.
fn populated_state() -> Arc<RwLock<DashboardState>> {
    Arc::new(RwLock::new(DashboardState {
        topology: sample_topology(),
        last_updated: Some(chrono::Utc::now()),
    }))
}

/// Create empty shared state.
fn empty_state() -> Arc<RwLock<DashboardState>> {
    Arc::new(RwLock::new(DashboardState::default()))
}

/// Create a WsClients container.
fn ws_clients() -> api::websocket::WsClients {
    Arc::new(RwLock::new(Vec::new()))
}

/// Build an actix-web test app with all routes configured.
fn build_app(
    state: Arc<RwLock<DashboardState>>,
    config: AppConfig,
) -> App<
    impl actix_web::dev::ServiceFactory<
        actix_web::dev::ServiceRequest,
        Config = (),
        Response = actix_web::dev::ServiceResponse<impl actix_web::body::MessageBody>,
        Error = actix_web::Error,
        InitError = (),
    >,
> {
    App::new()
        .app_data(web::Data::new(config))
        .app_data(web::Data::new(state))
        .app_data(web::Data::new(ws_clients()))
        .service(
            web::scope("/api")
                .route("/topology", web::get().to(api::routes::get_topology))
                .route("/metrics/{app_id}", web::get().to(api::routes::get_app_metrics))
                .route("/health", web::get().to(api::routes::health_check))
                .route("/config", web::get().to(api::routes::get_config)),
        )
        .route("/ws", web::get().to(api::websocket::ws_handler))
        .default_service(web::get().to(frontend::serve_index))
}

// ---------------------------------------------------------------------------
// Frontend serving tests
// ---------------------------------------------------------------------------

#[actix_web::test]
async fn test_frontend_serves_html() {
    let app = actix_test::init_service(build_app(empty_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/").to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers().get("content-type").unwrap(),
        "text/html; charset=utf-8"
    );
}

#[actix_web::test]
async fn test_frontend_contains_expected_markers() {
    let app = actix_test::init_service(build_app(empty_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/").to_request();
    let resp = actix_test::call_service(&app, req).await;
    let body = actix_test::read_body(resp).await;
    let html = String::from_utf8(body.to_vec()).unwrap();

    assert!(html.contains("<!DOCTYPE html>"), "should have doctype");
    assert!(html.contains("KafkaWorkflow"), "should have title");
    assert!(html.contains("<div id=\"app\">"), "should have app container");
    assert!(html.contains("<div id=\"topbar\">"), "should have topbar");
    assert!(html.contains("<div id=\"canvas\">"), "should have canvas");
    assert!(html.contains("<div id=\"panel\">"), "should have panel");
    assert!(html.contains("</script>"), "should have closing script tag");
}

#[actix_web::test]
async fn test_frontend_catchall_returns_html() {
    let app = actix_test::init_service(build_app(empty_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/some/unknown/path").to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers().get("content-type").unwrap(),
        "text/html; charset=utf-8"
    );
}

#[actix_web::test]
async fn test_frontend_contains_css_and_js() {
    let app = actix_test::init_service(build_app(empty_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/").to_request();
    let resp = actix_test::call_service(&app, req).await;
    let body = actix_test::read_body(resp).await;
    let html = String::from_utf8(body.to_vec()).unwrap();

    // CSS modules should be embedded
    assert!(html.contains("--role-producer"), "should contain CSS variables");
    assert!(html.contains("#topbar"), "should contain topbar CSS");

    // JS modules should be embedded
    assert!(html.contains("var State"), "should contain state.js");
    assert!(html.contains("var WS"), "should contain websocket.js");
    assert!(html.contains("var Sankey"), "should contain sankey.js");
    assert!(html.contains("var Dashboard"), "should contain dashboard.js");
    assert!(html.contains("var App"), "should contain app.js");
}

// ---------------------------------------------------------------------------
// Health check API tests
// ---------------------------------------------------------------------------

#[actix_web::test]
async fn test_health_check_returns_ok() {
    let app = actix_test::init_service(build_app(empty_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/api/health").to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);
}

#[actix_web::test]
async fn test_health_check_json_fields() {
    let app = actix_test::init_service(build_app(populated_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/api/health").to_request();
    let resp = actix_test::call_service(&app, req).await;
    let body: serde_json::Value = actix_test::read_body_json(resp).await;

    assert_eq!(body["status"], "ok");
    assert!(body["version"].is_string());
    assert!(body["uptime_secs"].is_number());
    assert!(body["last_updated"].is_string());
    assert_eq!(body["topology_nodes"], 4);
    assert_eq!(body["topology_edges"], 3);
}

#[actix_web::test]
async fn test_health_check_empty_state() {
    let app = actix_test::init_service(build_app(empty_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/api/health").to_request();
    let resp = actix_test::call_service(&app, req).await;
    let body: serde_json::Value = actix_test::read_body_json(resp).await;

    assert_eq!(body["status"], "ok");
    assert_eq!(body["topology_nodes"], 0);
    assert_eq!(body["topology_edges"], 0);
    assert!(body["last_updated"].is_null());
}

// ---------------------------------------------------------------------------
// Config API tests
// ---------------------------------------------------------------------------

#[actix_web::test]
async fn test_config_returns_safe_subset() {
    let mut config = test_config();
    config.kafka_username = Some("admin".to_string());
    config.kafka_password = Some("supersecret".to_string());

    let app = actix_test::init_service(build_app(empty_state(), config)).await;
    let req = actix_test::TestRequest::get().uri("/api/config").to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = actix_test::read_body_json(resp).await;
    // Safe fields present
    assert_eq!(body["kafka_bootstrap_servers"], "localhost:9092");
    assert_eq!(body["kafka_security_protocol"], "PLAINTEXT");
    assert_eq!(body["poll_interval_secs"], 5);
    assert_eq!(body["default_layout"], "sankey");

    // Credentials NOT present
    assert!(body.get("kafka_username").is_none());
    assert!(body.get("kafka_password").is_none());
}

#[actix_web::test]
async fn test_config_includes_layout() {
    let mut config = test_config();
    config.default_layout = "dashboard".to_string();

    let app = actix_test::init_service(build_app(empty_state(), config)).await;
    let req = actix_test::TestRequest::get().uri("/api/config").to_request();
    let resp = actix_test::call_service(&app, req).await;
    let body: serde_json::Value = actix_test::read_body_json(resp).await;

    assert_eq!(body["default_layout"], "dashboard");
}

// ---------------------------------------------------------------------------
// Topology API tests
// ---------------------------------------------------------------------------

#[actix_web::test]
async fn test_topology_returns_graph() {
    let app = actix_test::init_service(build_app(populated_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/api/topology").to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = actix_test::read_body_json(resp).await;
    assert!(body["nodes"].is_array());
    assert!(body["edges"].is_array());
    assert_eq!(body["nodes"].as_array().unwrap().len(), 4);
    assert_eq!(body["edges"].as_array().unwrap().len(), 3);
}

#[actix_web::test]
async fn test_topology_empty_state() {
    let app = actix_test::init_service(build_app(empty_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/api/topology").to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = actix_test::read_body_json(resp).await;
    assert!(body["nodes"].as_array().unwrap().is_empty());
    assert!(body["edges"].as_array().unwrap().is_empty());
}

#[actix_web::test]
async fn test_topology_node_structure() {
    let app = actix_test::init_service(build_app(populated_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/api/topology").to_request();
    let resp = actix_test::call_service(&app, req).await;
    let body: serde_json::Value = actix_test::read_body_json(resp).await;

    let nodes = body["nodes"].as_array().unwrap();

    // Find the orders topic node
    let orders = nodes
        .iter()
        .find(|n| n["id"] == "topic:orders")
        .expect("orders topic should exist");
    assert_eq!(orders["kind"], "topic");
    assert_eq!(orders["label"], "orders");
    assert_eq!(orders["metadata"]["partitions"], 12);
    assert_eq!(orders["metadata"]["replication"], 3);
    assert_eq!(orders["metadata"]["messages_in_sec"], 1240.0);

    // Find the Order Service app node
    let order_svc = nodes
        .iter()
        .find(|n| n["id"] == "app:order-service")
        .expect("order-service app should exist");
    assert_eq!(order_svc["kind"], "app");
    assert_eq!(order_svc["label"], "Order Service");
    assert_eq!(order_svc["metadata"]["team"], "commerce");
    assert_eq!(order_svc["metadata"]["total_produce_rate"], 1240.0);
}

#[actix_web::test]
async fn test_topology_edge_structure() {
    let app = actix_test::init_service(build_app(populated_state(), test_config())).await;
    let req = actix_test::TestRequest::get().uri("/api/topology").to_request();
    let resp = actix_test::call_service(&app, req).await;
    let body: serde_json::Value = actix_test::read_body_json(resp).await;

    let edges = body["edges"].as_array().unwrap();

    // Find produce edge: order-service -> orders
    let produce = edges
        .iter()
        .find(|e| e["source"] == "app:order-service" && e["target"] == "topic:orders")
        .expect("produce edge should exist");
    assert_eq!(produce["direction"], "produce");
    assert_eq!(produce["metrics"]["messages_per_sec"], 1240.0);
    assert!(produce["metrics"]["lag"].is_null());

    // Find consume edge: orders -> payment-service
    let consume = edges
        .iter()
        .find(|e| e["source"] == "topic:orders" && e["target"] == "app:payment-service")
        .expect("consume edge should exist");
    assert_eq!(consume["direction"], "consume");
    assert_eq!(consume["metrics"]["lag"], 42);
}

// ---------------------------------------------------------------------------
// App metrics API tests
// ---------------------------------------------------------------------------

#[actix_web::test]
async fn test_app_metrics_found() {
    let app = actix_test::init_service(build_app(populated_state(), test_config())).await;
    let req = actix_test::TestRequest::get()
        .uri("/api/metrics/order-service")
        .to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = actix_test::read_body_json(resp).await;
    assert_eq!(body["node"]["id"], "app:order-service");
    assert_eq!(body["node"]["label"], "Order Service");
    assert!(body["produce_edges"].is_array());
    assert!(body["consume_edges"].is_array());
    assert_eq!(body["produce_edges"].as_array().unwrap().len(), 1);
    assert_eq!(body["consume_edges"].as_array().unwrap().len(), 0);
}

#[actix_web::test]
async fn test_app_metrics_with_prefix() {
    let app = actix_test::init_service(build_app(populated_state(), test_config())).await;
    // Should also work with the app: prefix
    let req = actix_test::TestRequest::get()
        .uri("/api/metrics/app:order-service")
        .to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = actix_test::read_body_json(resp).await;
    assert_eq!(body["node"]["id"], "app:order-service");
}

#[actix_web::test]
async fn test_app_metrics_not_found() {
    let app = actix_test::init_service(build_app(populated_state(), test_config())).await;
    let req = actix_test::TestRequest::get()
        .uri("/api/metrics/nonexistent-app")
        .to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 404);

    let body: serde_json::Value = actix_test::read_body_json(resp).await;
    assert_eq!(body["error"], "Not Found");
    assert!(body["message"].as_str().unwrap().contains("nonexistent-app"));
}

#[actix_web::test]
async fn test_app_metrics_payment_service() {
    let app = actix_test::init_service(build_app(populated_state(), test_config())).await;
    let req = actix_test::TestRequest::get()
        .uri("/api/metrics/payment-service")
        .to_request();
    let resp = actix_test::call_service(&app, req).await;

    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = actix_test::read_body_json(resp).await;
    assert_eq!(body["node"]["label"], "Payment Service");
    // Payment service produces to payments AND consumes from orders
    assert_eq!(body["produce_edges"].as_array().unwrap().len(), 1);
    assert_eq!(body["consume_edges"].as_array().unwrap().len(), 1);
}

// ---------------------------------------------------------------------------
// Aggregator integration tests
// ---------------------------------------------------------------------------

#[test]
fn test_build_topology_with_app_mappings() {
    use kafka_workflow::aggregator;

    let snapshot = KafkaSnapshot {
        topics: vec![
            TopicInfo {
                name: "orders".to_string(),
                partitions: 6,
                replication_factor: 1,
            },
            TopicInfo {
                name: "payments".to_string(),
                partitions: 4,
                replication_factor: 1,
            },
        ],
        consumer_groups: vec![
            ConsumerGroupInfo {
                group_id: "payment-processor-group".to_string(),
                members: vec![GroupMember {
                    client_id: "payment-svc-001".to_string(),
                    host: "/10.0.1.5".to_string(),
                    assignments: vec![],
                }],
                topic_lags: {
                    let mut lags = HashMap::new();
                    let mut plags = HashMap::new();
                    plags.insert(0, 10);
                    plags.insert(1, 20);
                    lags.insert("orders".to_string(), plags);
                    lags
                },
            },
        ],
        topic_rates: HashMap::new(),
        warnings: Vec::new(),
    };

    let mappings = AppMappingConfig {
        mappings: vec![AppMapping {
            patterns: MappingPatterns {
                client_id: Some("payment-svc-*".to_string()),
                group_id: None,
                principal: None,
            },
            application: AppIdentity {
                name: "Payment Service".to_string(),
                team: Some("fintech".to_string()),
                color: Some("#8B5CF6".to_string()),
                produce_topics: vec!["payments".to_string()],
            },
        }],
    };

    let graph = aggregator::build_topology(&snapshot, &mappings);

    // Verify topic nodes
    let topics: Vec<_> = graph.nodes.iter().filter(|n| n.kind == NodeKind::Topic).collect();
    assert_eq!(topics.len(), 2);

    // Verify app node was resolved via mapping
    let apps: Vec<_> = graph.nodes.iter().filter(|n| n.kind == NodeKind::App).collect();
    assert_eq!(apps.len(), 1);
    assert_eq!(apps[0].label, "Payment Service");
    assert_eq!(apps[0].metadata.team, Some("fintech".to_string()));
    assert_eq!(apps[0].metadata.color, Some("#8B5CF6".to_string()));

    // Verify consume edge with lag
    let consume_edges: Vec<_> = graph
        .edges
        .iter()
        .filter(|e| e.direction == FlowDirection::Consume)
        .collect();
    assert_eq!(consume_edges.len(), 1);
    assert_eq!(consume_edges[0].metrics.lag, Some(30)); // 10 + 20
}

#[test]
fn test_build_topology_multiple_consumer_groups() {
    use kafka_workflow::aggregator;

    let snapshot = KafkaSnapshot {
        topics: vec![TopicInfo {
            name: "orders".to_string(),
            partitions: 6,
            replication_factor: 1,
        }],
        consumer_groups: vec![
            ConsumerGroupInfo {
                group_id: "payment-consumer-group".to_string(),
                members: vec![GroupMember {
                    client_id: "payment-svc-001".to_string(),
                    host: "/10.0.1.5".to_string(),
                    assignments: vec![],
                }],
                topic_lags: {
                    let mut lags = HashMap::new();
                    lags.insert("orders".to_string(), HashMap::from([(0, 5)]));
                    lags
                },
            },
            ConsumerGroupInfo {
                group_id: "analytics-consumer-group".to_string(),
                members: vec![GroupMember {
                    client_id: "analytics-001".to_string(),
                    host: "/10.0.2.1".to_string(),
                    assignments: vec![],
                }],
                topic_lags: {
                    let mut lags = HashMap::new();
                    lags.insert("orders".to_string(), HashMap::from([(0, 500), (1, 300)]));
                    lags
                },
            },
        ],
        topic_rates: HashMap::new(),
        warnings: Vec::new(),
    };

    let graph = aggregator::build_topology(
        &snapshot,
        &AppMappingConfig::default(),
    );

    let apps: Vec<_> = graph.nodes.iter().filter(|n| n.kind == NodeKind::App).collect();
    assert_eq!(apps.len(), 2);

    let consume_edges: Vec<_> = graph
        .edges
        .iter()
        .filter(|e| e.direction == FlowDirection::Consume)
        .collect();
    assert_eq!(consume_edges.len(), 2);

    // Analytics should have higher lag
    let analytics_edge = consume_edges
        .iter()
        .find(|e| e.target.contains("analytics"))
        .expect("analytics consume edge");
    assert_eq!(analytics_edge.metrics.lag, Some(800)); // 500 + 300
}

#[test]
fn test_build_topology_with_topic_rates() {
    use kafka_workflow::aggregator;
    use kafka_workflow::models::TopicRates;

    let mut topic_rates = HashMap::new();
    topic_rates.insert(
        "orders".to_string(),
        TopicRates {
            messages_in_per_sec: 1500.0,
            bytes_in_per_sec: 640000.0,
            bytes_out_per_sec: 1280000.0,
        },
    );

    let snapshot = KafkaSnapshot {
        topics: vec![TopicInfo {
            name: "orders".to_string(),
            partitions: 6,
            replication_factor: 3,
        }],
        consumer_groups: vec![],
        topic_rates,
        warnings: Vec::new(),
    };

    let graph = aggregator::build_topology(&snapshot, &AppMappingConfig::default());

    let orders = graph
        .nodes
        .iter()
        .find(|n| n.id == "topic:orders")
        .expect("orders node");
    assert_eq!(orders.metadata.messages_in_sec, Some(1500.0));
    assert_eq!(orders.metadata.bytes_in_sec, Some(640000.0));
    assert_eq!(orders.metadata.bytes_out_sec, Some(1280000.0));
}

// ---------------------------------------------------------------------------
// Identity resolution integration tests
// ---------------------------------------------------------------------------

#[test]
fn test_identity_resolution_with_yaml_file() {
    use kafka_workflow::aggregator::identity;

    // Load the actual app-mappings.yaml from the project
    let yaml_content = std::fs::read_to_string("config/app-mappings.yaml")
        .expect("config/app-mappings.yaml should exist");
    let config: AppMappingConfig = serde_yaml::from_str(&yaml_content).unwrap();

    // Verify mappings work for all simulator clients
    assert_eq!(
        identity::resolve_app_name(Some("order-svc-001"), None, None, &config),
        "Order Service"
    );
    assert_eq!(
        identity::resolve_app_name(Some("payment-svc-001"), None, None, &config),
        "Payment Service"
    );
    assert_eq!(
        identity::resolve_app_name(Some("inventory-svc-001"), None, None, &config),
        "Inventory Service"
    );
    assert_eq!(
        identity::resolve_app_name(Some("notification-svc-001"), None, None, &config),
        "Notification Service"
    );
    assert_eq!(
        identity::resolve_app_name(Some("analytics-001"), None, None, &config),
        "Analytics Engine"
    );
}

#[test]
fn test_identity_resolution_group_id_patterns() {
    use kafka_workflow::aggregator::identity;

    let yaml_content = std::fs::read_to_string("config/app-mappings.yaml")
        .expect("config/app-mappings.yaml should exist");
    let config: AppMappingConfig = serde_yaml::from_str(&yaml_content).unwrap();

    assert_eq!(
        identity::resolve_app_name(None, Some("payment-processor-group"), None, &config),
        "Payment Service"
    );
    assert_eq!(
        identity::resolve_app_name(None, Some("inventory-manager-group"), None, &config),
        "Inventory Service"
    );
    assert_eq!(
        identity::resolve_app_name(None, Some("analytics-engine-group"), None, &config),
        "Analytics Engine"
    );
}

// ---------------------------------------------------------------------------
// Model serialization integration tests
// ---------------------------------------------------------------------------

#[test]
fn test_topology_graph_json_roundtrip() {
    let graph = sample_topology();
    let json = serde_json::to_string(&graph).unwrap();
    let deserialized: TopologyGraph = serde_json::from_str(&json).unwrap();

    assert_eq!(deserialized.nodes.len(), graph.nodes.len());
    assert_eq!(deserialized.edges.len(), graph.edges.len());
    assert_eq!(deserialized.nodes[0].id, graph.nodes[0].id);
    assert_eq!(deserialized.edges[0].source, graph.edges[0].source);
}

#[test]
fn test_auto_detected_serializes_correctly() {
    // auto_detected: true should appear in JSON
    let mut meta = NodeMetadata::default();
    meta.auto_detected = true;
    let node = TopologyNode {
        id: "app:_unknown-producer-metrics".to_string(),
        kind: NodeKind::App,
        label: "Unknown (metrics)".to_string(),
        metadata: meta,
    };
    let json = serde_json::to_string(&node).unwrap();
    assert!(
        json.contains("\"auto_detected\":true"),
        "auto_detected: true should serialize; got: {}",
        json
    );

    // auto_detected: false (default) should be omitted
    let normal_node = TopologyNode {
        id: "app:order-service".to_string(),
        kind: NodeKind::App,
        label: "Order Service".to_string(),
        metadata: NodeMetadata::default(),
    };
    let json2 = serde_json::to_string(&normal_node).unwrap();
    assert!(
        !json2.contains("auto_detected"),
        "auto_detected: false should be omitted; got: {}",
        json2
    );
}

#[test]
fn test_ws_message_topology_snapshot_serialization() {
    let graph = sample_topology();
    let msg = WsMessage::TopologySnapshot {
        timestamp: chrono::Utc::now(),
        graph,
    };

    let json = serde_json::to_string(&msg).unwrap();
    assert!(json.contains("\"type\":\"topology_snapshot\""));
    assert!(json.contains("\"nodes\""));
    assert!(json.contains("\"edges\""));
    assert!(json.contains("topic:orders"));
    assert!(json.contains("app:order-service"));
}

#[test]
fn test_ws_message_metrics_update_serialization() {
    let mut edge_metrics = HashMap::new();
    edge_metrics.insert(
        "app:order-service->topic:orders".to_string(),
        EdgeMetrics {
            messages_per_sec: 1300.0,
            bytes_per_sec: 550000.0,
            lag: None,
            partitions: vec![],
        },
    );

    let mut node_metrics = HashMap::new();
    node_metrics.insert(
        "app:order-service".to_string(),
        NodeMetricUpdate {
            total_produce_rate: Some(1300.0),
            ..Default::default()
        },
    );

    let msg = WsMessage::MetricsUpdate {
        timestamp: chrono::Utc::now(),
        edge_metrics,
        node_metrics,
    };

    let json = serde_json::to_string(&msg).unwrap();
    assert!(json.contains("\"type\":\"metrics_update\""));
    assert!(json.contains("1300"));
}

#[test]
fn test_ws_message_topology_diff_serialization() {
    let msg = WsMessage::TopologyDiff {
        timestamp: chrono::Utc::now(),
        added_nodes: vec![TopologyNode {
            id: "app:new-service".to_string(),
            kind: NodeKind::App,
            label: "New Service".to_string(),
            metadata: NodeMetadata::default(),
        }],
        removed_nodes: vec!["app:old-service".to_string()],
        added_edges: vec![],
        removed_edges: vec!["app:old-service->topic:orders".to_string()],
    };

    let json = serde_json::to_string(&msg).unwrap();
    assert!(json.contains("\"type\":\"topology_diff\""));
    assert!(json.contains("new-service"));
    assert!(json.contains("old-service"));
}

// ---------------------------------------------------------------------------
// Error handling tests
// ---------------------------------------------------------------------------

#[test]
fn test_error_types_have_correct_status_codes() {
    use actix_web::ResponseError;
    use kafka_workflow::error::KfwError;

    assert_eq!(
        KfwError::Config("bad".into()).status_code(),
        actix_web::http::StatusCode::BAD_REQUEST
    );
    assert_eq!(
        KfwError::Kafka("down".into()).status_code(),
        actix_web::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        KfwError::Internal("oops".into()).status_code(),
        actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        KfwError::Database("locked".into()).status_code(),
        actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[test]
fn test_error_json_response() {
    use actix_web::ResponseError;
    use kafka_workflow::error::KfwError;

    let err = KfwError::Config("invalid port".into());
    let response = err.error_response();
    assert_eq!(response.status(), actix_web::http::StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------
// Config validation tests
// ---------------------------------------------------------------------------

#[test]
fn test_config_valid_protocols() {
    for protocol in &["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] {
        let mut config = test_config();
        config.kafka_security_protocol = protocol.to_string();
        if protocol.starts_with("SASL") {
            config.kafka_sasl_mechanism = Some("PLAIN".to_string());
        }
        // Should not panic
        config.safe_subset();
    }
}

#[test]
fn test_config_safe_subset_structure() {
    let config = test_config();
    let safe = config.safe_subset();

    // All expected fields present
    assert!(safe.get("kafka_bootstrap_servers").is_some());
    assert!(safe.get("kafka_security_protocol").is_some());
    assert!(safe.get("poll_interval_secs").is_some());
    assert!(safe.get("server_host").is_some());
    assert!(safe.get("server_port").is_some());
    assert!(safe.get("default_layout").is_some());
    assert!(safe.get("log_level").is_some());

    // Secrets never present
    assert!(safe.get("kafka_username").is_none());
    assert!(safe.get("kafka_password").is_none());
}

// ---------------------------------------------------------------------------
// App mapping YAML parsing integration tests
// ---------------------------------------------------------------------------

#[test]
fn test_app_mappings_yaml_file_parses() {
    let content = std::fs::read_to_string("config/app-mappings.yaml")
        .expect("config/app-mappings.yaml should exist");
    let config: AppMappingConfig = serde_yaml::from_str(&content).unwrap();

    // Should have mappings for all 5 apps (some with multiple patterns)
    assert!(config.mappings.len() >= 5, "should have at least 5 mapping rules");

    // Verify all apps are covered
    let app_names: Vec<_> = config.mappings.iter().map(|m| m.application.name.as_str()).collect();
    assert!(app_names.contains(&"Order Service"));
    assert!(app_names.contains(&"Payment Service"));
    assert!(app_names.contains(&"Inventory Service"));
    assert!(app_names.contains(&"Notification Service"));
    assert!(app_names.contains(&"Analytics Engine"));
}

#[test]
fn test_app_mappings_have_teams() {
    let content = std::fs::read_to_string("config/app-mappings.yaml").unwrap();
    let config: AppMappingConfig = serde_yaml::from_str(&content).unwrap();

    for mapping in &config.mappings {
        assert!(
            mapping.application.team.is_some(),
            "Mapping for '{}' should have a team",
            mapping.application.name
        );
    }
}

#[test]
fn test_app_mappings_have_colors() {
    let content = std::fs::read_to_string("config/app-mappings.yaml").unwrap();
    let config: AppMappingConfig = serde_yaml::from_str(&content).unwrap();

    for mapping in &config.mappings {
        assert!(
            mapping.application.color.is_some(),
            "Mapping for '{}' should have a color",
            mapping.application.name
        );
    }
}

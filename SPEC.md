# KafkaWorkflow — Real-Time Kafka Topology & Throughput Visualization

## 1. Problem Statement

Kafka's broker-level metadata exposes rich consumer information (group ID, lag, offsets) but treats producers as largely anonymous. Operators need a **single live diagram** that answers:

- Which applications produce to which topics?
- Which applications consume from which topics?
- What is the current throughput (msg/s, bytes/s) for each edge?
- Where are the bottlenecks right now?

This spec defines a system that **discovers** producer/consumer applications, **collects** per-app throughput metrics, and **renders** a real-time directed-graph diagram in a browser.

---

## 2. Goals & Non-Goals

### Goals
- Real-time topology diagram: applications as nodes, topics as nodes, directed edges showing data flow
- Per-edge throughput annotation (messages/sec, bytes/sec) updated every few seconds
- Per-application aggregate rates for both produce and consume sides
- Consumer lag overlay per consumer-group/topic/partition
- Zero application code changes required (metric collection via Kafka protocol + JMX)
- Support for multiple Kafka clusters

### Non-Goals
- Message content inspection or schema analysis (phase 2)
- Alerting or PagerDuty integration (defer to existing alerting stacks)
- Historical trend analysis beyond a short rolling window (defer to Prometheus/Grafana)
- Replacing Kafka monitoring tools — this focuses on the **topology + flow** view

---

## 3. Data Sources & Collection Strategy

### 3.1 Consumer-Side Discovery (High Confidence)

| Data Point | Source | Method |
|---|---|---|
| Consumer group IDs | Kafka AdminClient | `listConsumerGroups()` |
| Group members (client.id, host) | Kafka AdminClient | `describeConsumerGroups()` |
| Topic/partition assignments | Kafka AdminClient | `describeConsumerGroups()` |
| Committed offsets | Kafka AdminClient | `listConsumerGroupOffsets()` |
| Lag per partition | Computed | `log-end-offset - committed-offset` |
| Fetch rate (msg/s, bytes/s) | Broker JMX | `kafka.server:type=FetcherStats` per client-id |

**Application identity:** Derived from `client.id` and/or `group.id` conventions. Most organizations embed the application name in one of these fields (e.g., `order-service-consumer`).

### 3.2 Producer-Side Discovery (Requires Strategy)

Producers don't register with brokers the way consumers do. We use a **layered approach**:

| Layer | Method | Fidelity | Overhead |
|---|---|---|---|
| **L1: ACLs** | `kafka-acls --list` — principals with WRITE permission per topic | Medium — maps principals to topics, not throughput | None (read-only) |
| **L2: Broker JMX** | `kafka.server:type=Produce,client-id=*` metrics | High — per-client-id produce rate | JMX scrape |
| **L3: Message headers** | Convention: producers set `X-Source-App` header | Highest — exact app + version | Requires producer cooperation |
| **L4: Connection tracking** | Broker `RequestMetrics` per connection IP + client-id | Medium — maps IPs to produce traffic | JMX scrape |

**Recommended:** Combine **L2 (JMX)** for throughput with **L1 (ACLs)** or **L3 (headers)** for identity. If organizations enforce `client.id` naming conventions, L2 alone is sufficient.

### 3.3 Topic Metadata

| Data Point | Source |
|---|---|
| Topic list | AdminClient `listTopics()` |
| Partition count | AdminClient `describeTopics()` |
| Replication factor | AdminClient `describeTopics()` |
| Messages-in rate | Broker JMX `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=*` |
| Bytes-in / bytes-out | Broker JMX `kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec,topic=*` |
| Log size per partition | AdminClient `describeLogDirs()` |

---

## 4. Architecture

```
+---------------------+      +---------------------+      +-------------------+
|   Kafka Cluster     |      |  KafkaWorkflow      |      |   Browser UI      |
|                     |      |  Backend             |      |                   |
|  Brokers (JMX) ---------> |  Collector           |      |  D3.js Force      |
|  AdminClient API -------> |  Aggregator     =========>  |  Directed Graph   |
|  (ACLs, Groups,    |      |  WebSocket Server    |      |                   |
|   Topics, Offsets)  |      |  REST API            |      |  Live Throughput  |
+---------------------+      +---------------------+      |  Annotations      |
                                     |                     +-------------------+
                              +------+------+
                              |  SQLite /   |
                              |  TimescaleDB|
                              |  (rolling   |
                              |   window)   |
                              +-------------+
```

### 4.1 Backend Components

```
src/
  main.rs              — Server bootstrap (actix-web), graceful shutdown
  config.rs            — CLI args + env vars (cluster endpoints, JMX ports, poll interval)
  collector/
    mod.rs             — Orchestrates all collectors on a timer
    admin_client.rs    — Kafka AdminClient wrapper (topics, groups, offsets, ACLs)
    jmx_scraper.rs     — JMX metric collection from brokers (produce/fetch rates per client-id)
    header_sampler.rs  — Optional: sample recent messages for X-Source-App headers
  aggregator/
    mod.rs             — Merges collector outputs into a unified topology model
    topology.rs        — Graph model: App nodes, Topic nodes, Edges with throughput
    identity.rs        — Resolves client-id / principal / header → application name
    lag.rs             — Lag computation and per-group tracking
  api/
    mod.rs             — REST endpoints
    routes.rs          — GET /api/topology, GET /api/metrics/{app}, GET /api/health
    websocket.rs       — WebSocket broadcast of topology diffs
  models.rs            — Shared types: TopologyGraph, AppNode, TopicNode, Edge, Metrics
  database.rs          — Rolling-window metric storage (last N minutes)
  error.rs             — Error types
  frontend/
    (embedded SPA — HTML/CSS/JS assembled at build time)
```

### 4.2 Frontend Components

```
src/frontend/
  shell_head.html
  shell_mid.html
  shell_foot.html
  styles/
    variables.css      — Theme tokens, colors for producer/consumer/topic
    layout.css         — Full-viewport graph canvas + side panel
    graph.css          — Node shapes, edge styles, throughput labels
    panel.css          — Detail panel (click a node to inspect)
    legend.css         — Color/shape legend
  js/
    state.js           — Reactive state store (topology, selected node, filters)
    websocket.js       — Connect to backend, receive topology diffs, update state
    graph.js           — D3.js force-directed graph renderer
    edges.js           — Animated edge rendering with throughput annotations
    panel.js           — Side panel: per-app detail, per-topic detail, lag table
    filters.js         — Filter by app, topic, consumer group, min-throughput
    app.js             — Initialization, event wiring
```

---

## 5. Topology Graph Model

### 5.1 Node Types

```
TopologyNode:
  id:       String          # unique identifier
  kind:     App | Topic     # determines shape + color
  label:    String          # display name
  metadata: NodeMetadata    # details shown on hover/click

AppNode (kind = App):
  app_name:        String
  client_ids:      Vec<String>
  hosts:           Vec<String>
  consumer_groups: Vec<String>     # empty for pure producers
  total_produce_rate:  f64         # aggregate msg/s across all topics
  total_consume_rate:  f64         # aggregate msg/s across all topics

TopicNode (kind = Topic):
  topic_name:      String
  partitions:      u32
  replication:     u32
  messages_in_sec: f64
  bytes_in_sec:    f64
  bytes_out_sec:   f64
```

### 5.2 Edge Types

```
Edge:
  source:      String       # node id
  target:      String       # node id
  direction:   Produce | Consume
  metrics:     EdgeMetrics

EdgeMetrics:
  messages_per_sec:  f64
  bytes_per_sec:     f64
  lag:               Option<u64>   # only for consume edges
  partitions:        Vec<u32>      # which partitions this edge covers
```

### 5.3 Visual Encoding

| Element | Shape | Color | Annotation |
|---|---|---|---|
| Application (producer only) | Rectangle | Blue `#3B82F6` | App name, total msg/s out |
| Application (consumer only) | Rectangle | Green `#10B981` | App name, total msg/s in, lag |
| Application (both) | Rectangle | Purple `#8B5CF6` | App name, both rates |
| Topic | Hexagon / Pill | Orange `#F59E0B` | Topic name, partition count |
| Produce edge | Solid arrow → topic | Blue, width ∝ throughput | `{N} msg/s` label |
| Consume edge | Dashed arrow → app | Green, width ∝ throughput | `{N} msg/s` + lag badge |

### 5.4 Edge Width Scaling

Edge stroke width scales logarithmically with throughput to prevent high-throughput edges from dominating:

```
width = BASE_WIDTH + LOG_SCALE * ln(1 + messages_per_sec / REFERENCE_RATE)
```

Where `BASE_WIDTH = 1.5px`, `LOG_SCALE = 3`, `REFERENCE_RATE = 100 msg/s`.

### 5.5 Animated Flow

Edges use SVG dash-offset animation to show "particle flow" in the direction of data movement. Animation speed scales linearly with throughput (capped at a maximum to remain readable).

---

## 6. Real-Time Update Protocol

### 6.1 WebSocket Messages (Server → Client)

```json
// Full topology snapshot (sent on connect and periodically)
{
  "type": "topology_snapshot",
  "timestamp": "2026-03-02T10:00:00Z",
  "graph": {
    "nodes": [ ... ],
    "edges": [ ... ]
  }
}

// Incremental metric update (sent every poll interval)
{
  "type": "metrics_update",
  "timestamp": "2026-03-02T10:00:05Z",
  "edge_metrics": {
    "order-service->orders": { "messages_per_sec": 1240, "bytes_per_sec": 524000 },
    "orders->payment-service": { "messages_per_sec": 1238, "bytes_per_sec": 510000, "lag": 12 }
  },
  "node_metrics": {
    "order-service": { "total_produce_rate": 1240, "total_consume_rate": 0 },
    "orders": { "messages_in_sec": 1240, "bytes_in_sec": 524000 }
  }
}

// Topology change (new app, new topic, removed consumer group)
{
  "type": "topology_diff",
  "timestamp": "2026-03-02T10:01:00Z",
  "added_nodes": [ ... ],
  "removed_nodes": [ "temp-debug-consumer" ],
  "added_edges": [ ... ],
  "removed_edges": [ ... ]
}
```

### 6.2 Update Cadence

| Event | Interval | Notes |
|---|---|---|
| Full snapshot | On connect + every 60s | Corrects any drift |
| Metrics update | Every 5s (configurable) | Lightweight — numbers only |
| Topology diff | On change detection | Triggered by poller discovering new/removed apps/topics |

---

## 7. Application Identity Resolution

The hardest problem: mapping a `client.id` or connection to a human-readable application name.

### 7.1 Resolution Chain (highest priority first)

```
1. Explicit mapping file (config/app-mappings.yaml)
   - client_id_pattern: "order-svc-*"  →  app: "Order Service"

2. Message header (X-Source-App)
   - Sampled from recent messages on each topic

3. Consumer group.id
   - group.id: "payment-consumer-group"  →  app: "Payment Service"

4. ACL principal
   - principal: "User:inventory-app"  →  app: "Inventory App"

5. client.id direct use
   - client.id: "rdkafka-abc123"  →  app: "rdkafka-abc123" (fallback)
```

### 7.2 Mapping Configuration

```yaml
# config/app-mappings.yaml
mappings:
  - patterns:
      client_id: "order-svc-*"
      group_id: "order-*"
    application:
      name: "Order Service"
      team: "commerce"
      color: "#3B82F6"    # optional override

  - patterns:
      principal: "User:payment-*"
    application:
      name: "Payment Service"
      team: "fintech"

# Regex patterns supported
  - patterns:
      client_id: "^analytics-pipeline-v\\d+"
    application:
      name: "Analytics Pipeline"
      team: "data"
```

---

## 8. UI Interactions

### 8.1 Graph Canvas
- **Pan & zoom** — mouse drag + scroll wheel (D3 zoom behavior)
- **Node drag** — reposition nodes; physics simulation pauses on drag
- **Hover node** — tooltip with key metrics, highlight connected edges
- **Click node** — open detail panel on the right side
- **Hover edge** — show throughput tooltip with sparkline (last 60s)
- **Click edge** — open edge detail: per-partition breakdown, lag histogram

### 8.2 Detail Panel (Right Side)

**When an App node is selected:**
```
+------------------------------------------+
| Order Service                        [x] |
|------------------------------------------|
| Team: commerce                           |
| Hosts: 10.0.1.5, 10.0.1.6               |
| Client IDs: order-svc-001, order-svc-002 |
|                                          |
| PRODUCING TO              msg/s  bytes/s |
| ─────────────────────────────────────── |
|  orders                   1,240  524 KB  |
|  order-events               310   82 KB  |
|                                          |
| CONSUMING FROM            msg/s     lag  |
| ─────────────────────────────────────── |
|  inventory-updates          890      3   |
|  payment-results            310      0   |
|                                          |
| [Throughput Chart — last 5 min]          |
| ████▇▆▇████▇▆▅▆▇████▇▆▇████            |
+------------------------------------------+
```

**When a Topic node is selected:**
```
+------------------------------------------+
| Topic: orders                       [x]  |
|------------------------------------------|
| Partitions: 12  |  Replication: 3        |
| Retention: 7d   |  Cleanup: delete       |
|                                          |
| PRODUCERS                     msg/s      |
| ─────────────────────────────────────── |
|  Order Service                1,240      |
|  Backfill Job                    15      |
|                                          |
| CONSUMERS              group        lag  |
| ─────────────────────────────────────── |
|  Payment Service   payment-cg        0   |
|  Analytics         analytics-cg  4,201   |
|  Fraud Detection   fraud-cg         12   |
|                                          |
| [Partition Lag Heatmap]                  |
| P0 ██ P1 ██ P2 ██ P3 ██ P4 ██ P5 ██    |
| P6 ██ P7 ██ P8 ░░ P9 ██ P10██ P11██    |
+------------------------------------------+
```

### 8.3 Controls Bar (Top)

```
[ Cluster: prod-us-east ▾ ]  [ Filter apps... ]  [ Filter topics... ]
[ Min throughput: 0 msg/s ]  [ Show lag badges: ✓ ]  [ Layout: Force | Dagre | Manual ]
[ Pause updates ]  [ Screenshot ]  [ Export JSON ]
```

### 8.4 Layout Algorithms

| Layout | Best For | Library |
|---|---|---|
| **Force-directed** (default) | Exploratory; organic clustering | D3-force |
| **Dagre (layered)** | Pipeline-style left-to-right flow | dagre-d3 |
| **Manual** | User-positioned; persisted to localStorage | Custom |

---

## 9. Configuration

### 9.1 Environment Variables / CLI Args

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Comma-separated broker list |
| `KAFKA_JMX_ENDPOINTS` | (none) | Comma-separated `host:port` for JMX scraping |
| `KAFKA_SASL_MECHANISM` | (none) | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` |
| `KAFKA_SSL_CA_LOCATION` | (none) | Path to CA certificate |
| `KAFKA_USERNAME` | (none) | SASL username |
| `KAFKA_PASSWORD` | (none) | SASL password |
| `APP_MAPPING_FILE` | `config/app-mappings.yaml` | Path to identity mapping config |
| `POLL_INTERVAL_SECS` | `5` | Metric collection interval |
| `HEADER_SAMPLE_ENABLED` | `false` | Enable message header sampling |
| `HEADER_SAMPLE_TOPICS` | `*` | Topics to sample headers from |
| `ROLLING_WINDOW_MINUTES` | `30` | How long to retain metric history |
| `SERVER_HOST` | `0.0.0.0` | HTTP bind address |
| `SERVER_PORT` | `8080` | HTTP port |
| `RUST_LOG` | `info` | Log level |

---

## 10. Technology Choices

| Component | Choice | Rationale |
|---|---|---|
| Language | **Rust** | Performance, safety, same stack as GWD |
| HTTP framework | **actix-web** | Proven, WebSocket support, familiar |
| Kafka client | **rdkafka** (rust-rdkafka) | Production-grade, wraps librdkafka |
| JMX scraping | **jolokia** (HTTP-JSON bridge) or **j4rs** | Jolokia avoids JVM dependency |
| Frontend | **Vanilla JS + D3.js v7** | No build step, force-directed graph native |
| Graph layout | **D3-force** + **dagre** | Force for exploration, dagre for pipelines |
| Storage | **SQLite** | Lightweight rolling-window metric store |
| Build | **build.rs** | Assemble frontend into binary (same as GWD) |

---

## 11. Metric Collection Detail

### 11.1 JMX via Jolokia

Each Kafka broker runs Jolokia as a JVM agent (standard in most deployments). The collector queries:

```
# Per-topic produce rate
GET http://{broker}:8778/jolokia/read/kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic={topic}

# Per-client-id produce rate
GET http://{broker}:8778/jolokia/read/kafka.server:type=Produce,client-id={client_id}

# Per-client-id fetch rate
GET http://{broker}:8778/jolokia/read/kafka.server:type=Fetch,client-id={client_id}

# Partition log end offsets
GET http://{broker}:8778/jolokia/read/kafka.log:type=Log,name=LogEndOffset,topic={topic},partition={n}
```

### 11.2 AdminClient Polling

```rust
// Pseudocode for the collection cycle
async fn collect_cycle(admin: &AdminClient, jmx: &JolokiaClient) -> TopologySnapshot {
    // 1. Discover topics
    let topics = admin.list_topics().await?;

    // 2. Discover consumer groups + members
    let groups = admin.list_consumer_groups().await?;
    let group_details = admin.describe_consumer_groups(&groups).await?;

    // 3. Get committed offsets + compute lag
    let offsets = admin.list_consumer_group_offsets(&groups).await?;
    let end_offsets = admin.list_offsets(&topics, OffsetSpec::Latest).await?;
    let lag = compute_lag(&offsets, &end_offsets);

    // 4. Scrape JMX for throughput
    let produce_rates = jmx.scrape_produce_rates().await?;
    let fetch_rates = jmx.scrape_fetch_rates().await?;

    // 5. Resolve identities
    let apps = resolve_applications(&group_details, &produce_rates, &mappings);

    // 6. Build topology graph
    build_topology(apps, topics, produce_rates, fetch_rates, lag)
}
```

---

## 12. Phased Delivery

### Phase 1 — MVP (Dual-View)
- [ ] Backend: AdminClient poller (topics, consumer groups, offsets, lag)
- [ ] Backend: JMX scraper via Jolokia (per-topic rates)
- [ ] Backend: Identity resolution from consumer group.id + client.id
- [ ] Backend: WebSocket broadcast of topology snapshots
- [ ] Backend: REST API (GET /api/topology, /api/metrics, /api/health)
- [ ] Frontend: **Sankey Flow view** — 3-column layout (Producers → Topics → Consumers), topic-colored Bezier flows, rate labels, lag badges, endpoint topic-dot indicators
- [ ] Frontend: **Dashboard Grid view** — summary KPI cards, per-app cards with sparklines, per-topic cards with partition heatmaps; producing topics in blue tags, consuming topics in green tags
- [ ] Frontend: **Layout switcher** — top-bar tabs or `--layout` CLI flag to choose default view at launch; runtime toggle between views
- [ ] Frontend: Click-to-inspect detail panel (topic/app detail, sparkline, partition lag heatmap)
- [ ] Frontend: WebSocket live updates with animated flow lines
- [ ] Config: app-mappings.yaml support
- [ ] Build: build.rs assembles frontend (shell HTML + CSS + JS) → embedded binary

### Phase 2 — Enhanced Metrics
- [ ] Per-client-id JMX metrics (producer-level throughput)
- [ ] Edge width scaling proportional to throughput (already in MVP mockup)
- [ ] Consumer lag badges on edges (already in MVP mockup)
- [ ] Partition-level lag heatmap in detail panel (already in MVP mockup)
- [ ] Rolling-window sparklines (last 5 min)
- [ ] Hover-highlight: dim all flows except the hovered one

### Phase 3 — Multi-Cluster & Polish
- [ ] Multi-cluster support (cluster selector dropdown)
- [ ] Message header sampling for producer identity
- [ ] Manual layout mode with localStorage persistence
- [ ] Screenshot / export functionality
- [ ] ACL-based producer discovery
- [ ] Topic configuration display
- [ ] Dark/light theme toggle

### Phase 4 — Advanced (Future)
- [ ] Schema Registry integration (show message schemas on edges)
- [ ] Prometheus metrics endpoint (`/metrics`) for external alerting
- [ ] Kafka Streams topology overlay (processor nodes)
- [ ] Connect connector discovery
- [ ] Historical playback (time slider)

---

## 13. Open Questions

1. **JMX access:** Do target clusters have Jolokia enabled, or do we need to support raw JMX (RMI) as well?
2. **Producer identity convention:** Is there an existing `client.id` naming convention, or do we need to bootstrap `app-mappings.yaml` from scratch?
3. **Scale:** How many topics and consumer groups? (affects poll interval feasibility — 100s of groups are fine at 5s, 10,000+ may need batching)
4. **Auth:** Do clusters use SASL/SSL? Need to plan credential management.
5. **Deployment:** Standalone binary, Docker, or Kubernetes sidecar?

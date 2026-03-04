# KafkaWorkflow — Architecture

## System Overview

KafkaWorkflow is a single-binary monitoring dashboard that visualizes Kafka cluster topology and throughput in real time. It collects metadata from Kafka brokers, resolves application identities, constructs a directed graph, and streams updates to connected browsers.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           KFW Process                                   │
│                                                                         │
│  ┌─────────────┐   ┌──────────────┐   ┌────────────────────────────┐   │
│  │  Collector   │──>│  Aggregator  │──>│  Shared State              │   │
│  │  (tokio bg)  │   │              │   │  Arc<RwLock<DashboardState>>│  │
│  └──────┬───────┘   └──────────────┘   └─────┬──────────┬───────────┘  │
│         │                                     │          │              │
│  ┌──────┴───────┐                      ┌──────┴──┐  ┌───┴──────────┐  │
│  │ AdminClient  │                      │ REST API│  │ WS Broadcast │  │
│  │ (watermarks) │                      │ actix   │  │ mpsc channels│  │
│  └──────────────┘                      └─────────┘  └──────────────┘  │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  Frontend (embedded via include_str!)                             │   │
│  │  Sankey View  |  Dashboard View  |  Detail Panel                 │   │
│  └──────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
         │                    ▲                    ▲
         │                    │                    │
    ┌────┴────────┐    ┌──────┴──────┐     ┌──────┴──────┐
    │ Kafka       │    │ Browser     │     │ Browser     │
    │ Cluster     │    │ (REST)      │     │ (WebSocket) │
    └─────────────┘    └─────────────┘     └─────────────┘
```

## Data Flow

### Collection Cycle (every N seconds)

```
1. AdminClient (KafkaCollector)
   ├── listTopics()
   ├── fetchMetadata()
   ├── fetchGroupList()
   │   └── per group:
   │       ├── members
   │       ├── client_ids
   │       └── hosts
   ├── per topic-partition:
   │   ├── committed offsets
   │   ├── high watermarks
   │   └── lag = high - committed
   └── Watermark rate computation:
       ├── Track prev_watermarks per topic-partition
       ├── messages_in_per_sec = delta_messages / elapsed_secs
       └── topic_rates included in KafkaSnapshot

                         ↓
                   KafkaSnapshot
                   (topics, groups, lag, topic_rates)
                         ↓
                    2. Aggregator (7.5 steps)
                    ├── Create topic nodes (+ watermark rates)
                    ├── Discover consumer apps (from groups)
                    ├── Build produce edges (App → Topic)
                    ├── Auto-detect orphan producers (watermark activity)
                    ├── Resolve identities (app-mappings.yaml)
                    ├── Build app nodes (producer/consumer/both roles)
                    ├── Distribute topic rates to edges
                    └── Recompute aggregate per-app rates
                         ↓
                   TopologyGraph { nodes, edges }
                         ↓
              ┌──────────┴──────────┐
              ↓                     ↓
    3. Update DashboardState   4. WS Broadcast
       (Arc<RwLock>)              topology_snapshot → all clients
                                  + topology.txt export (on change)
```

### Application Identity Resolution

```
Input: client_id, group_id, principal
         ↓
1. Check app-mappings.yaml (glob patterns)
   Match? → return application.name
         ↓
2. Use group.id, strip common suffixes
   (-consumer-group, -consumer, -cg, -group, _consumer, _cg, etc.)
   Non-empty? → return stripped name
         ↓
3. Use client.id directly
         ↓
4. "unknown"
```

## Module Responsibilities

### `src/config.rs`
- Parses 13 config fields from CLI args (`clap::Parser`) and env vars
- Validates security protocol, layout, SASL requirements, poll interval
- `safe_subset()` strips credentials for the `/api/config` endpoint
- Custom `Debug` impl redacts passwords with `***`

### `src/models.rs`
- **TopologyGraph** — `{ nodes: Vec<TopologyNode>, edges: Vec<TopologyEdge> }`
- **TopologyNode** — `{ id, kind: App|Topic, label, metadata: NodeMetadata }`
- **TopologyEdge** — `{ source, target, direction: Produce|Consume, metrics: EdgeMetrics }`
- **WsMessage** — tagged enum: `TopologySnapshot | MetricsUpdate | TopologyDiff`
- **AppMappingConfig** — deserialized from YAML, holds glob-pattern identity rules
- **Collector types** — `KafkaSnapshot` (includes `topic_rates`), collector intermediates

### `src/collector/admin_client.rs`
- Wraps `rdkafka::AdminClient` and `BaseConsumer`
- Configures SASL/SSL from `AppConfig`
- `collect()` → `KafkaSnapshot` (topics, consumer groups with lag)
- Lag computation: committed offsets vs high watermarks per partition
- Filters internal topics (`__*`) and own collector group

### `src/aggregator/topology.rs`
- Core graph construction from `KafkaSnapshot` + `AppMappingConfig` (7.5 steps)
- `AppAccumulator` tracks per-app state during construction
- Node IDs: `app:order-service`, `topic:orders`
- Consumer edges enriched with per-partition lag sums
- Step 3.5: auto-detect orphan producers via watermark activity
- Topic watermark rates distributed evenly across edges (per-client breakdown not available)
- App aggregate rates recomputed from enriched edges

### `src/aggregator/identity.rs`
- `resolve_app_name()` — 4-level fallback chain
- `resolve_app_metadata()` — team + color from mappings
- `matches_mapping()` — glob pattern AND logic (all specified patterns must match)
- `strip_common_suffixes()` — removes 8 common consumer group name suffixes

### `src/api/routes.rs`
- `get_topology()` — returns full graph JSON
- `get_app_metrics()` — returns app node + produce/consume edges for one app
- `health_check()` — status, version, uptime, node/edge counts
- `get_config()` — safe config subset (no credentials)

### `src/api/websocket.rs`
- `WsClients` = `Arc<RwLock<Vec<UnboundedSender<String>>>>`
- `ws_handler()` — upgrade, send initial snapshot, register client, spawn reader/writer tasks
- `broadcast()` — send to all clients, retain only connected ones
- Uses `actix_web::rt::spawn` for !Send WebSocket sessions

### `src/frontend/mod.rs`
- `INDEX_HTML` embedded via `include_str!(concat!(env!("OUT_DIR"), "/index.html"))`
- Catch-all route serves the SPA

## Frontend Architecture

```
build.rs assembles at compile time:
  shell_head.html  →  <!DOCTYPE>, <meta>, <style>
  styles/*.css     →  10 CSS modules (variables, layout, topbar, cards, sankey, dashboard, panel, broker, wizard)
  shell_mid.html   →  </style>, <body>, <div id="app">, <script>
  js/*.js          →  10 JS modules (state, utils, websocket, sankey, dashboard, panel, app, broker, wizard, init)
  shell_foot.html  →  </script></body></html>
```

### JS Module Dependency Graph

```
init.js
  └── App.init()                    (app.js)
      ├── buildTopbar()             Build top navigation bar
      ├── buildCanvas()             Create view containers
      ├── fetchConfig()             GET /api/config for default_layout
      └── Wire events:
          ├── topologyChanged  →    rerender() + updateTopbarStats()
          ├── viewChanged      →    switchView() + rerender()
          ├── nodeSelected     →    Panel.render() + Sankey.highlight()
          └── connectionChanged →   updateConnectionStatus()

WS.connect()                        (websocket.js)
  ├── onmessage → handleMessage()
  │   ├── topology_snapshot → State.setTopology()
  │   └── metrics_update   → applyMetricsUpdate() → emit topologyChanged
  └── onclose → reconnect with exponential backoff

State                                (state.js)
  ├── topology, selectedNode, currentView, connected
  ├── on(event, fn) / emit(event, data)
  └── Helper: getNode, getEdgesForNode, getApps, getTopics

Views:
  Sankey.render(topology)            (sankey.js)  — SVG flow diagram
  Dashboard.render(topology)         (dashboard.js) — Card grid
  Panel.render(node, edges)          (panel.js) — Right sidebar detail

Utils                                (utils.js)
  ├── Topic colors (15 hue-shifted palette)
  ├── Rate/byte/number formatting
  ├── Lag severity (ok/warn/crit) thresholds
  ├── Role detection (producer/consumer/both)
  ├── DOM helpers: el(), svgEl(), svgText()
  └── Edge computation helpers
```

## Topology Graph Model

### Node Types

| Type | ID Format | Shape (Sankey) | Color |
|------|-----------|---------------|-------|
| App (producer only) | `app:order-service` | Rectangle | Blue `#3B82F6` |
| App (consumer only) | `app:analytics-engine` | Rectangle | Green `#10B981` |
| App (both) | `app:payment-service` | Rectangle | Purple `#8B5CF6` |
| Topic | `topic:orders` | Rectangle with color stripe | Unique from palette |

### Edge Types

| Direction | Source → Target | Style | Annotations |
|-----------|----------------|-------|-------------|
| Produce | App → Topic | Solid animated Bezier | rate label (msg/s) |
| Consume | Topic → App | Animated Bezier | rate label + lag badge |

### Edge Width Scaling

Stroke width scales logarithmically:
```
width = BASE_WIDTH + LOG_SCALE * ln(1 + messages_per_sec / REFERENCE_RATE)
```
Where `BASE_WIDTH = 1.5px`, `LOG_SCALE = 3`, `REFERENCE_RATE = 100 msg/s`.

## WebSocket Protocol

### Server → Client Messages

| Type | When | Content |
|------|------|---------|
| `topology_snapshot` | On connect + each poll tick | Full `{ graph: { nodes, edges } }` |
| `metrics_update` | Each poll tick (future) | Incremental `{ edge_metrics, node_metrics }` |
| `topology_diff` | On topology change (future) | `{ added_nodes, removed_nodes, ... }` |

Currently only `topology_snapshot` is emitted. `metrics_update` and `topology_diff` are defined in the protocol but reserved for Phase 2 optimization.

## Docker Development Environment

```
docker-compose.yml
├── kafka (KRaft mode)
│   ├── Port 9092 — client connections
│   └── confluentinc/cp-kafka:7.7.1
└── simulator (Python)
    ├── Creates 5 topics (orders, payments, inventory-updates, order-events, notifications)
    ├── 5 producer streams (80–500 msg/s with ±15% jitter)
    ├── 4 consumer groups (speed 0.55–1.0 to simulate lag)
    └── Reports stats every 10s
```

## Error Handling

```
KfwError
├── Kafka(String)     → 503 Service Unavailable
├── Jmx(String)       → 503 Service Unavailable
├── Config(String)    → 400 Bad Request
├── Io(io::Error)     → 500 Internal Server Error
├── Serde(json::Error)→ 500 Internal Server Error
├── Database(String)  → 500 Internal Server Error
└── Internal(String)  → 500 Internal Server Error
```

All errors return JSON: `{ "error": "...", "message": "..." }`.

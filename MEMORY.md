# KafkaWorkflow — Project Memory

## Project Overview
Real-time Kafka topology & throughput visualization dashboard. Rust backend (actix-web) with embedded single-file HTML frontend. Discovers producers/consumers from Kafka AdminClient + Jolokia JMX, resolves identities via glob-pattern mapping, renders a directed-graph topology in the browser.

## Key Files — Backend
- `src/main.rs` — actix-web server bootstrap, routing, CORS, background collector spawn
- `src/config.rs` — CLI args (clap) + env vars: Kafka, JMX, SASL, server, layout; validates + redacts credentials
- `src/models.rs` — All types: TopologyGraph, nodes (App/Topic), edges (Produce/Consume), WsMessage protocol, AppMappingConfig, collector intermediates
- `src/error.rs` — `KfwError` enum (7 variants) with actix ResponseError + HTTP status codes
- `src/collector/mod.rs` — Background poll loop: AdminClient → JMX → aggregator → DashboardState → WS broadcast
- `src/collector/admin_client.rs` — KafkaCollector: metadata, consumer groups, lag computation (committed offsets vs watermarks)
- `src/collector/jmx_scraper.rs` — JolokiaScraper: per-topic rates, per-client produce/fetch rates via Jolokia REST
- `src/aggregator/mod.rs` — Delegates to topology::build_topology()
- `src/aggregator/topology.rs` — Graph construction (8 steps): topic nodes, consumer-side app discovery, producer-side JMX discovery, edges with lag, topic-rate distribution to edges, app-rate recomputation, deterministic sorting
- `src/aggregator/identity.rs` — 4-level resolution: explicit mappings → group.id suffix strip → client.id → "unknown"
- `src/api/routes.rs` — REST: GET /api/topology, /api/metrics/{app_id}, /api/health, /api/config
- `src/api/websocket.rs` — WS upgrade, initial snapshot, mpsc broadcast, auto-cleanup disconnected clients
- `src/frontend/mod.rs` — `include_str!` of build.rs-assembled index.html; catch-all serve

## Key Files — Frontend
- `build.rs` — Assembles shell_head + 8 CSS + shell_mid + 8 JS + shell_foot → `$OUT_DIR/index.html`
- `src/frontend/styles/` — 8 CSS files: variables, layout, topbar, cards, sankey, dashboard, panel, legend
- `src/frontend/js/` — 8 JS files: state, utils, websocket, sankey, dashboard, panel, app, init
- Views: **Sankey flow** (3-column producers→topics→consumers, animated Bezier flows, scrollable) + **Dashboard grid** (KPI cards, app/topic grids)

## Key Files — Config & Docker
- `config/app-mappings.yaml` — Glob-pattern identity mappings for 5 apps (Order, Payment, Inventory, Notification, Analytics)
- `docker-compose.yml` — KRaft-mode Kafka broker (Jolokia on :8778) + Python traffic simulator
- `docker/kafka.Dockerfile` — cp-kafka:7.7.1 + Jolokia JVM agent jar
- `docker/simulator/` — Python simulator: 5 producers, 4 consumers, intentional lag on analytics-engine
- `run.sh` — Launch helper: `--dev` (cargo run), `--docker` (compose up), `--full` (compose down -v + rebuild + cargo run)

## Architecture
- **Server:** actix-web with CORS, embedded HTML frontend
- **Collector:** Background tokio task polling Kafka AdminClient + optional Jolokia JMX
- **Aggregator:** Merges collector outputs → TopologyGraph (nodes + edges + metrics); distributes topic-level JMX rates to edges when per-client rates unavailable; deterministic node/edge sorting
- **Identity:** Glob-pattern app-mappings.yaml → resolve client.id/group.id → human-readable app names
- **Real-time:** WebSocket broadcast via mpsc channels, topology_snapshot on connect + each tick
- **Shared state:** `Arc<RwLock<DashboardState>>` for topology, `WsClients` for WS connections
- **Frontend:** Modular source files assembled by build.rs → compile-time embedded via include_str!

## Config (CLI/Env)
`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_JMX_ENDPOINTS`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`,
`KAFKA_USERNAME`, `KAFKA_PASSWORD`, `APP_MAPPING_FILE`, `POLL_INTERVAL_SECS`, `ROLLING_WINDOW_MINUTES`,
`SERVER_HOST`, `SERVER_PORT`, `DEFAULT_LAYOUT`, `RUST_LOG`

## Build & Test
- `cargo build` / `cargo run` — Build and run locally (connects to localhost:9092)
- `./run.sh` — Launch helper (--dev, --docker, --full modes)
- `docker compose up -d` — Start Kafka + simulator dev environment
- `cargo test` — 75 tests (42 unit + 33 integration) across all modules
- Frontend changes require recompile (build.rs assembles at build time)

## Important Patterns
- Node IDs prefixed: `app:order-service`, `topic:orders`
- Edge direction: Produce = App→Topic, Consume = Topic→App
- Lag = sum of per-partition (high_watermark - committed_offset)
- Topic-level JMX rates (BrokerTopicMetrics) distributed evenly to edges when per-client MBeans unavailable
- App aggregate rates recomputed from enriched edges (not from per-client JMX alone)
- Nodes sorted by ID, edges by source+target for deterministic API output
- Frontend sorts producers/consumers/topics alphabetically for stable vertical positioning
- SVG text truncated with `truncSvg()` (estimated char width = fontSize × 0.62) since SVG has no text-overflow
- Sankey view scrollable for large topologies (>20 topics); legend capped at 12 entries
- Member partition assignments intentionally stubbed (rdkafka limitation); lag-based discovery compensates
- Credential redaction in Debug impl and safe_subset() API
- Frontend sparklines use random placeholder data (not connected to real historical metrics)
- `run.sh --full` uses `docker compose down -v` to clear all Kafka topics/data before restart

## Recent Changes
- **fbbf2f5** — Distribute topic JMX rates to edges, fix UI overflow and scrolling
- **02c6029** — Fix topology: producers and consumers now visible in Sankey
- **af03123** — Fix Sankey topic overlap when many topics are present
- **76def83** — Add run.sh with all launch modes

## Documentation Files
- `SPEC.md` — Full specification with data model, UI interactions, phased delivery
- `README.md` — Quick start, config reference, architecture
- `ARCHITECTURE.md` — Detailed architecture with data flow diagrams
- `PLAN.md` — Roadmap: Phase 1 MVP status, Phase 2-5 future work
- `MEMORY.md` — This file; project context for resuming sessions

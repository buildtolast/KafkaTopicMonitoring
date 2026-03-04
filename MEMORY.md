# KafkaWorkflow — Project Memory

## Project Overview
Real-time Kafka topology & throughput visualization dashboard. Rust backend (actix-web) with embedded single-file HTML frontend. Discovers producers/consumers from Kafka AdminClient metadata, computes throughput rates from watermark diffs, resolves identities via glob-pattern mapping, renders a directed-graph topology in the browser.

## Key Files — Backend
- `src/main.rs` — actix-web server bootstrap, routing, CORS, background collector spawn
- `src/config.rs` — CLI args (clap) + env vars: Kafka, SASL, server, layout; validates + redacts credentials
- `src/models.rs` — All types: TopologyGraph, nodes (App/Topic), edges (Produce/Consume), WsMessage protocol, AppMappingConfig, collector intermediates (KafkaSnapshot includes topic_rates)
- `src/error.rs` — `KfwError` enum (6 variants) with actix ResponseError + HTTP status codes
- `src/collector/mod.rs` — Background poll loop: AdminClient → aggregator → DashboardState → WS broadcast; topology summary export (`topology.txt`)
- `src/collector/admin_client.rs` — KafkaCollector: metadata, consumer groups, lag computation (committed offsets vs watermarks), watermark-diff rate computation (messages_in_per_sec)
- `src/aggregator/mod.rs` — Delegates to topology::build_topology()
- `src/aggregator/topology.rs` — Graph construction (7.5 steps): topic nodes, consumer-side app discovery, produce edges, auto-detect orphan producers, app nodes, topic-rate distribution, app-rate recomputation, deterministic sorting
- `src/aggregator/identity.rs` — 4-level resolution: explicit mappings → service prefix → group.id suffix strip → client.id → "unknown"
- `src/api/routes.rs` — REST: GET /api/topology, /api/metrics/{app_id}, /api/health, /api/config
- `src/api/broker.rs` — Runtime broker connection (GET/POST /api/broker), topic listing/filtering (/api/topics/*)
- `src/api/websocket.rs` — WS upgrade, initial snapshot, mpsc broadcast, auto-cleanup disconnected clients
- `src/frontend/mod.rs` — `include_str!` of build.rs-assembled index.html; catch-all serve

## Key Files — Frontend
- `build.rs` — Assembles shell_head + 10 CSS + shell_mid + 10 JS + shell_foot → `$OUT_DIR/index.html`
- `src/frontend/styles/` — 10 CSS files: variables, layout, topbar, cards, sankey, dashboard, panel, broker, wizard
- `src/frontend/js/` — 10 JS files: state, utils, websocket, sankey, dashboard, panel, broker, wizard, app, init
- Views: **Sankey flow** (3-column producers→topics→consumers, animated Bezier flows, dynamic card widths, scrollable, +/- zoom controls, SVG export button) + **Dashboard grid** (KPI cards, app/topic grids)
- **Detail panel** split into scrollable detail area (top 60%) + fixed topics list (bottom 40%)
- **Startup wizard** (`wizard.js`/`wizard.css`): full-screen overlay on first launch, 2-step (connect → topics), skipped via `kfw_broker_config` in localStorage
- **Broker panel** (`broker.js`/`broker.css`): gear icon in topbar, runtime broker/SASL config + topic filter

## Key Files — Config & Docker
- `config/app-mappings.yaml` — Glob-pattern identity mappings for 5 apps (Order, Payment, Inventory, Notification, Analytics)
- `docker-compose.yml` — KRaft-mode Kafka broker (port 9092 only) + Python traffic simulator
- `docker/kafka.Dockerfile` — Plain cp-kafka:7.7.1 image (no JMX/Jolokia dependencies)
- `docker/simulator/` — Python simulator: 5 producers, 4 consumers, intentional lag on analytics-engine
- `run.sh` — Launch helper: `--dev` (cargo run), `--docker` (compose up), `--full` (compose down -v + rebuild + cargo run)

## Architecture
- **Server:** actix-web with CORS, embedded HTML frontend
- **Collector:** Background tokio task polling Kafka AdminClient; computes throughput rates from watermark diffs between polls (no JMX/Jolokia needed)
- **Aggregator:** Merges collector outputs → TopologyGraph (nodes + edges + metrics); distributes topic-level rates to edges; deterministic node/edge sorting
- **Identity:** Glob-pattern app-mappings.yaml → resolve client.id/group.id → human-readable app names; service prefix auto-grouping
- **Real-time:** WebSocket broadcast via mpsc channels, topology_snapshot on connect + each tick
- **Shared state:** `Arc<RwLock<DashboardState>>` for topology, `WsClients` for WS connections, `Arc<RwLock<String>>` for brokers, `SharedSecurityConfig` + `SharedTopicFilter` + `CollectorGeneration` for runtime broker changes
- **Frontend:** Modular source files assembled by build.rs → compile-time embedded via include_str!

## Rate Computation
- KafkaCollector tracks `prev_watermarks: HashMap<String, HashMap<i32, i64>>` and `prev_poll_time`
- Each poll fetches high watermarks for all partitions of all topics
- `messages_in_per_sec = total_delta_messages / elapsed_seconds` (diff from previous poll)
- First poll returns 0 rates (no baseline); rates appear on second poll (~5 seconds)
- Byte rates left at 0.0 (watermarks only track message counts, not byte volumes)
- `topic_rates` stored inside `KafkaSnapshot` and used directly by topology builder

## Config (CLI/Env)
`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`,
`KAFKA_USERNAME`, `KAFKA_PASSWORD`, `APP_MAPPING_FILE`, `POLL_INTERVAL_SECS`, `ROLLING_WINDOW_MINUTES`,
`SERVER_HOST`, `SERVER_PORT`, `DEFAULT_LAYOUT`, `RUST_LOG`

## Build & Test
- `cargo build` / `cargo run` — Build and run locally (connects to localhost:9092)
- `./run.sh` — Launch helper (--dev, --docker, --full modes)
- `docker compose up -d` — Start Kafka + simulator dev environment
- `cargo test` — 98 tests (64 unit + 34 integration) across all modules
- Rust 1.75+ required, librdkafka bundled via cmake-build feature
- Frontend changes require recompile (build.rs assembles at build time)

## Important Patterns
- Node IDs prefixed: `app:order-service`, `topic:orders`
- Edge direction: Produce = App→Topic, Consume = Topic→App
- Lag = sum of per-partition (high_watermark - committed_offset)
- Topic-level watermark rates distributed evenly to edges (per-client breakdown not available from watermarks)
- App aggregate rates recomputed from enriched edges
- Nodes sorted by ID, edges by source+target for deterministic API output
- Frontend sorts producers/consumers/topics alphabetically for stable vertical positioning
- Dynamic card widths: `measureTextW()` computes per-column widths (min S(150)/S(145), max S(280)/S(240)); columns positioned with flow gaps; `truncSvg()` is safety-net only
- Sankey uses dynamic viewBox (W = containerWidth / zoom); S() helper scales all spatial dimensions
- Font sizes are fixed pixel values (not scaled): names 12px, rates 15px, topic names/rates 13px, labels 9px
- Font-weights: names 500, rates 600, labels 400 (lighter than default bold for clean appearance)
- Stroke-widths: app cards 1, topic cards 1.2, topic glow 0.8 (thin, not heavy)
- Zoom controls: +/- buttons (10% steps, 50%-200% range), persisted in localStorage (`kfw_zoom`)
- Sankey view scrollable for large topologies (>20 topics)
- Panel split: `.panel-detail-area` (flex: 6, scrollable) + `.panel-topics-area` (flex: 4, fixed bottom with own scroll)
- SVG export: `exportTopologySvg()` in app.js clones live Sankey SVG, adds background/fonts/timestamp, strips animations, triggers browser download
- DocumentFragment double-buffering for flicker-free re-renders in Sankey + Dashboard
- Deselect buttons use `mousedown` (not `click`) to avoid race with DOM replacement during re-renders
- Escape key globally deselects the current node
- Topology summary exported to `topology.txt` on structure changes (fingerprint-based change detection)
- Auto-detected producers: watermark-based orphan detection; sticky via localStorage inventory (`kfw_auto_producers`)
- User-assigned names: producers (`kfw_producer_names`), apps/consumers (`kfw_app_names`)
- Broker config persisted in localStorage (`kfw_broker_config`), wizard skipped on return visits
- Credential redaction in Debug impl and safe_subset() API
- Frontend sparklines use random placeholder data (not connected to real historical metrics)
- `run.sh --full` uses `docker compose down -v` to clear all Kafka topics/data before restart

## Recent Changes
- **0b6e695** — Remove canvas topic legend; split panel into detail area (60%) + fixed topics list (40%)
- **5a9e5e0** — Dynamic Sankey card widths based on text content (measureTextW, per-column min/max)
- **2a8c0a1** — Client-side SVG export button (replaces backend auto-export)
- **b38707d** — Fix innerHTML accumulation freeze, stale selectedNode after merge

## Documentation Files
- `SPEC.md` — Full specification with data model, UI interactions, phased delivery
- `README.md` — Quick start, config reference, architecture, use cases & benefits
- `ARCHITECTURE.md` — Detailed architecture with data flow diagrams
- `PLAN.md` — Roadmap: Phase 1 MVP status through 1.7, Phase 2-5 future work
- `TODO.md` — Enhancement backlog organized by category
- `MEMORY.md` — This file; project context for resuming sessions

# KafkaWorkflow — Development Plan

## Phase 1 — MVP (Complete ✓)

### Backend
- [x] Config: CLI args + env vars (Kafka, SASL/SSL, server, layout)
- [x] Error handling: KfwError enum with actix ResponseError
- [x] Models: TopologyGraph, nodes, edges, WsMessage protocol, AppMappingConfig
- [x] Kafka AdminClient: topics, consumer groups, members, lag computation
- [x] Identity resolution: glob-pattern app-mappings.yaml, suffix stripping, fallback chain
- [x] Topology aggregator: graph construction from AdminClient data
- [x] REST API: /api/topology, /api/metrics/{app_id}, /api/health, /api/config
- [x] WebSocket: upgrade, initial snapshot, broadcast to all clients
- [x] Frontend serving: build.rs assembly, include_str! embedding, catch-all route
- [x] 36 unit tests across all modules

### Frontend
- [x] Sankey flow view: 3-column layout, animated Bezier flows, rate labels, lag badges
- [x] Dashboard grid view: KPI summary cards, app grid, topic grid
- [x] Detail panel: app/topic inspection with metrics, producing/consuming lists
- [x] View switcher: Sankey/Dashboard tabs in topbar
- [x] WebSocket client: auto-reconnect with exponential backoff
- [x] State management: event-based pub/sub (topologyChanged, viewChanged, nodeSelected)
- [x] Dark theme with comprehensive design tokens

### Infrastructure
- [x] Docker: KRaft Kafka + Python traffic simulator
- [x] App identity mapping config (5 apps)
- [x] Integration tests (33 tests)
- [x] `run.sh` launch helper (--dev, --docker, --full modes)

## Phase 1.1 — Bug Fixes & Stabilization (Complete ✓)

### Backend Fixes
- [x] Fix consumer lag query using wrong group ID in admin_client.rs
- [x] Fix produce edges never populated in topology.rs (producer-side app creation)
- [x] Fix Jolokia JMX BindException in Docker (correct agent config)
- [x] Distribute topic-level JMX rates (BrokerTopicMetrics) to edges when per-client MBeans unavailable
- [x] Recompute app-level aggregate rates from enriched edges
- [x] Deterministic node/edge sorting (nodes by ID, edges by source+target)

### Frontend Fixes
- [x] Fix Sankey topic overlap when many topics are present
- [x] Alphabetical sorting of producers/consumers/topics for stable vertical positioning
- [x] SVG text truncation for long topic and app names (ellipsis overflow)
- [x] Preserve P+C role badge visibility by constraining name width
- [x] Strip `topic:` prefix from dot labels and endpoint labels
- [x] Scrollable Sankey view for large topologies (>20 topics)
- [x] Legend capped at 12 topics with "+N more" indicator

### Infrastructure Fixes
- [x] `run.sh --full` clears all Kafka topics/data via `docker compose down -v`

## Phase 1.2 — JMX Removal & Rate Simplification (Complete ✓)

### Backend
- [x] Remove Jolokia JMX scraper entirely (deleted jmx_scraper.rs)
- [x] Remove `reqwest` HTTP client dependency (was only used for Jolokia)
- [x] Remove `Jmx` error variant and reqwest From impl from KfwError
- [x] Remove `kafka_jmx_endpoints` config field from AppConfig
- [x] Remove `JmxMetrics` and `ClientRate` types from models
- [x] Add watermark-based rate computation to KafkaCollector (prev_watermarks + prev_poll_time)
- [x] Move `topic_rates` into KafkaSnapshot (was separate JmxMetrics param)
- [x] Simplify topology builder from 8 steps to 7 (no JMX producer-side discovery)
- [x] Update build_topology() signature: 2 params (snapshot + mappings) instead of 3

### Frontend
- [x] Reduce Sankey card font sizes for screen-appropriate text
  - Producer/Consumer names: 12→10, rates: 17→13, labels: 9→8
  - Topic names: 13→11, rates: 14→11

### Infrastructure
- [x] Simplify Docker: plain cp-kafka:7.7.1 (no Jolokia jar, no entrypoint.sh)
- [x] Remove Jolokia port mapping (8778) from docker-compose.yml
- [x] Remove KAFKA_OPTS javaagent from docker-compose.yml
- [x] Delete docker/entrypoint.sh

### Test Impact
- 69 tests pass (36 unit + 33 integration) — down from 75 due to removed JMX tests
- Renamed `test_build_topology_with_jmx_topic_rates` → `test_build_topology_with_topic_rates`
- Removed `KfwError::Jmx` assertion test

## Phase 1.3 — Responsive UI & Zoom Controls (Complete ✓)

### Frontend
- [x] Dynamic SVG viewBox: W = containerWidth / zoomLevel (1 SVG unit ≈ 1 CSS pixel at zoom=1)
- [x] Scale factor S() for all spatial dimensions (cards, padding, offsets, radii)
- [x] Fixed font sizes (not scaled) for crisp rendering at any resolution
- [x] Lighter font-weights: names 500 (was 600), rates 600 (was 700), labels 400
- [x] Thinner borders: app cards 1 (was 1.5), topic cards 1.2 (was 2), glow 0.8 (was 1)
- [x] Zoom controls overlay: +/- buttons, 10% steps, 50%-200% range, reset button
- [x] Zoom persisted in localStorage (`kfw_zoom`), survives page reloads
- [x] Zoom styles: glassmorphism overlay, hover/active states, tabular-nums label

### Known Limitations (Acceptable for MVP)
- Sparklines use random placeholder data (no historical metric storage yet)
- Partition lag heatmap uses default green (no per-partition data in panel yet)
- Cluster badge shows "..." (cluster name not fetched)
- Member partition assignments stubbed (rdkafka limitation; lag-based discovery compensates)
- Only `topology_snapshot` WS messages sent (no incremental `metrics_update` or `topology_diff`)
- Watermark rates distributed evenly across edges (no per-client breakdown from watermarks)
- Byte rates not available from watermarks (only message counts)
- First poll shows 0 rates (no previous watermark baseline); rates appear on second poll

## Phase 1.4 — Runtime Broker Config & Startup Wizard (Complete ✓)

### Backend
- [x] `SecurityConfig` struct extractable from `AppConfig` for runtime reuse
- [x] `validate_brokers()` utility for broker address validation
- [x] `KafkaCollector::new_from_security()` — create collector from runtime broker/security config
- [x] `KafkaCollector::collect_filtered()` — topic filter support (empty = all)
- [x] `KafkaCollector::list_available_topics()` — list non-internal topics
- [x] `SharedTopicFilter` / `CollectorGeneration` — shared mutable state for runtime changes
- [x] Collector loop checks generation counter, recreates Kafka client on config change
- [x] REST API: `GET/POST /api/broker`, `GET /api/topics/available`, `POST /api/topics/filter`
- [x] 9 new unit tests (SecurityConfig, validate_brokers, BrokerRequest/Response, TopicFilterRequest, AvailableTopicsResponse)

### Frontend
- [x] Broker connection panel (gear icon in topbar): bootstrap servers, SASL/SSL, connect/disconnect
- [x] Topic filter panel: load topics, select/deselect all, apply filter
- [x] Startup wizard: full-screen overlay with topology flow logo SVG
  - Step 1: broker connection form (pre-filled from localStorage)
  - Step 2: topic selection after successful connect
  - Skip option for localhost:9092 defaults
  - Fade-in/out animations, step indicator dots
- [x] `wizard.css` + `wizard.js` — new modular files added to build.rs
- [x] State extensions: `brokerConfig`, `availableTopics`, `trackedTopics` with events
- [x] localStorage persistence (`kfw_broker_config`): wizard skipped on return visits

### Test Impact
- 78 tests pass (45 unit + 33 integration) — up from 69

## Phase 1.5 — Auto-Detection, Sticky Producers & UI Polish (Complete ✓)

### Backend
- [x] Automatic producer detection: orphan topics with `messages_in_per_sec > 0` but no mapped producer get synthetic "Unknown Producer" nodes
- [x] `auto_detected: bool` field on `NodeMetadata` with serde skip-serializing-if-false
- [x] Step 3.5 in topology builder: watermark-based orphan producer discovery
- [x] Service prefix auto-grouping: extract service names from consumer group IDs
- [x] Consumer config fix: removed producer-only rdkafka properties from consumer settings
- [x] 6 new unit tests + 1 integration test for auto-detection

### Frontend
- [x] Sticky auto-detected producers: localStorage inventory (`kfw_auto_producers`) persists producers across refreshes
- [x] Re-injection logic: topology merge re-adds missing inventory entries, prunes stale/replaced ones
- [x] User-assigned producer names: input box on auto-detected producer detail panel, persisted to localStorage (`kfw_producer_names`)
- [x] Flicker-free rendering: DocumentFragment double-buffering in Sankey + Dashboard views
- [x] Topic legend panel: standalone HTML panel at bottom-right of canvas (replaced SVG overlay)
- [x] Related producers section: selecting a consumer shows all producers feeding same topics
- [x] Auto-detected producer styling: amber/dashed cards, "?" badge, hint text
- [x] Scroll position preservation across re-renders

### Test Impact
- 98 tests pass (64 unit + 34 integration) — up from 78

## Phase 1.6 — Rate Fixes, Topology Export & Naming (Complete ✓)

### Backend
- [x] Fix stale rates: collector now inserts zero-rate entries for all known topics (not just active ones)
- [x] Fix topology builder: always update edge rates including zero (removed `> 0.0` guards)
- [x] Fix app aggregate rates: clear to `None` when zero instead of keeping stale values
- [x] Topology export: `export_topology_summary()` writes human-readable `topology.txt` on disk
- [x] Change detection: `topology_fingerprint()` using DefaultHasher — only exports when structure changes
- [x] 10s retry delay when Kafka broker is unavailable (was spamming every tick)

### Frontend
- [x] Fix producer rename hang: re-render panel in `topologyChanged` handler to stay in sync
- [x] Fix deselect after merge: auto-deselect if selected node was removed by producer merge
- [x] Fix X button unreliable: changed click to mousedown events (race condition with DOM replacement)
- [x] Escape key deselects current node
- [x] Consumer/app name editing: `kfw_app_names` localStorage, `setAppName()`/`getAppName()` API
- [x] Always-visible topics list: detail panel shows topics even when no node is selected
- [x] Sticky producer re-injection uses 0 rate instead of cached stale value
- [x] Auto-detected producer SVG badge changed from `?` to `P`

### Test Impact
- 98 tests pass (64 unit + 34 integration) — unchanged

## Phase 1.7 — SVG Export, Dynamic Layout & Panel Restructure (Complete ✓)

### Backend
- [x] Remove dead backend SVG export code (~450 lines): `export_topology_svg()` and 5 helpers (`format_rate_short`, `format_lag`, `lag_colors`, `truncate_str`, `escape_xml`)

### Frontend
- [x] Client-side SVG export: `exportTopologySvg()` — clones live Sankey SVG, adds background/fonts/timestamp, strips animations, triggers browser download
- [x] Export button in topbar (⤓ icon) with tooltip "Export topology as SVG"
- [x] Dynamic Sankey card widths: `measureTextW()` computes per-column widths
  - Per-column min/max: apps S(150)–S(280), topics S(145)–S(240)
  - Dynamic column positioning with flow curve gaps (min S(50))
  - ViewBox auto-expands when cards are too wide for container
- [x] Remove canvas topic legend overlay (bottom-right `.topic-legend-panel`)
- [x] Split detail panel into scrollable detail area (flex: 6) + fixed topics area (flex: 4)
  - Topics list always rendered in bottom area with independent scrolling
  - Border separator between detail and topics areas
- [x] Resizable panel with drag handle, localStorage persistence, double-click reset

### Test Impact
- 98 tests pass (64 unit + 34 integration) — unchanged

## Phase 1.8 — Cloud Optimization, Live Progress & Loading UX (Complete ✓)

### Backend — Cloud Performance
- [x] Upgrade rdkafka 0.36 → 0.39 (fix null-pointer UB in GroupInfo::members)
- [x] Tune rdkafka timeouts for Confluent Cloud SSL reliability
- [x] Watermark cache: fetch once per cycle, reuse for rate computation + all lag queries
- [x] Cached group consumers: reuse per-group BaseConsumer across polls (avoid SSL re-handshake)
- [x] Reduced per-partition watermark timeout 5s→2s, metadata timeout 30s→15s
- [x] Parallel watermark fetching: sharded BaseConsumer pool (8 shards default, configurable 1-64)
  - `WATERMARK_PARALLELISM` config (env + CLI), round-robin topic distribution
  - AtomicU32 progress counter per shard, JoinSet + tokio::select polling every 500ms
  - 10K partitions: ~500s sequential → ~42s with 12 shards (12x speedup)

### Backend — Live Progress & Validation
- [x] `verify_connection()` — validates credentials at startup with real metadata fetch
- [x] Lazy collector startup: retry loop with WS status broadcasts instead of fatal failure
- [x] `spawn_blocking` for rdkafka FFI calls to prevent tokio executor starvation
- [x] HTTP server starts immediately (UI loads while collector connects)
- [x] CollectorStatus WsMessage (message, step, total_steps) broadcast at each collection phase
- [x] CollectorWarnings WsMessage — ACL/authorization error detection and broadcast
  - `is_auth_error()` detects authorization/ACL keywords in rdkafka errors
  - `KafkaSnapshot.warnings` field collects auth errors during collection
- [x] TopicPreview WsMessage — early topic list after metadata fetch (before watermarks/groups)
- [x] `collect_filtered()` accepts optional progress callback
- [x] Per-cluster app-mappings: `config/clusters/<name>/app-mappings.yaml` with global fallback
  - `APP_MAPPING_DIR` config, cluster_name in broker API, reloads mappings on broker change

### Frontend — Loading & Progress UX
- [x] Full loading screen: centered logo, animated progress bar with %, step counter, bouncing dots
- [x] Step-weighted progress calculation with sub-step detail parsing ("42/120 topics" → %)
- [x] Inline auth warning banners during loading (dismissable orange bar with guidance)
- [x] Topic preview: early placeholder rendering of topic nodes with dashed edges during connect
- [x] Topbar subtle poll status: "Polling… 42%" with pulsing dot (replaces full step cycling)
- [x] Cluster name field in broker panel (persisted in localStorage), topbar badge shows cluster name
- [x] `State.collectorStatus`, `collectorWarnings`, `topicPreview` + corresponding events

### Test Impact
- 98 tests pass (64 unit + 34 integration) — unchanged

## Phase 2 — Enhanced Metrics

- [ ] Rolling-window metric storage in SQLite (last N minutes of per-edge rates)
- [ ] Real sparklines: serve historical rate data via REST, render in frontend
- [ ] Incremental `metrics_update` WebSocket messages (lightweight number-only updates)
- [ ] `topology_diff` WebSocket messages (add/remove nodes/edges without full snapshot)
- [ ] Partition-level lag data in the detail panel heatmap
- [x] Focus mode: selecting a node dims unrelated flows and highlights connected paths (done in Phase 1.7)
- [ ] Edge width animation on metric change

## Phase 3 — Additional Views

- [ ] Force-directed graph view (D3-force, exploratory clustering)
- [ ] Pipeline view (left-to-right horizontal flow diagram)
- [ ] Metro map view (subway-style route visualization)
- [ ] Layout switcher expanded to support all views
- [ ] Manual layout mode with localStorage persistence

Mockup HTML files exist for all three views:
- `mockup-pipeline.html` — horizontal pipeline sections
- `mockup-metro.html` — neon-glow metro route map
- `mockup.html` — force-directed graph with D3

## Phase 4 — Multi-Cluster & Polish

- [ ] Multi-cluster support: cluster selector dropdown, per-cluster collector instances
- [ ] Message header sampling for producer identity (X-Source-App)
- [ ] ACL-based producer discovery (kafka-acls --list)
- [ ] Topic configuration display (retention, cleanup policy)
- [ ] Dark/light theme toggle
- [x] SVG export — client-side Sankey export with embedded fonts/background/timestamp (done in Phase 1.7)
- [ ] PNG export (rasterize SVG or html2canvas)
- [ ] JSON topology dump export
- [x] Keyboard shortcuts — Escape key deselects current node (done in Phase 1.6)

## Phase 5 — Advanced (Future)

- [ ] Schema Registry integration (show message schemas on edges)
- [ ] Prometheus metrics endpoint (`/metrics`) for external alerting
- [ ] Kafka Streams topology overlay (processor nodes)
- [ ] Connect connector discovery
- [ ] Historical playback (time slider over rolling window)

## Testing Plan

### Unit Tests (64 existing)
- Config validation and credential redaction
- Error type status codes and conversions
- Model serialization roundtrips
- Identity resolution (all fallback levels)
- Topology graph construction (nodes, edges, lag)
- Topic watermark rate distribution to edges
- Auto-detected producer discovery (orphan topics, mapped override, zero-rate skip)

### Integration Tests (34 existing)
- HTTP server startup and route handling
- REST API responses (topology, health, config, metrics)
- WebSocket connection and initial snapshot
- Frontend HTML serving (content-type, includes expected markers)
- App identity mapping file loading
- Error responses (404 for unknown app)

### End-to-End Testing (Manual)
1. `docker compose up -d` — start Kafka + simulator
2. `cargo run` — start KFW
3. Open `http://localhost:8080` — verify topology appears
4. Switch between Sankey/Dashboard views
5. Click nodes to inspect detail panel
6. Verify lag badges update (analytics-engine should show lag)
7. Verify non-zero msg/s rates appear after ~10 seconds (second poll cycle)
8. Test +/- zoom controls: zoom to 80%, 150%, reset to 100%
9. Stop/start simulator to verify topology updates

## File Checklist for New Features

When adding a new feature, check:
1. `src/models.rs` — new types or fields
2. `src/config.rs` — new config options (also update validate(), safe_subset(), Debug)
3. Backend module — implementation
4. `src/api/routes.rs` — new REST endpoints
5. `src/main.rs` — register new routes
6. Frontend JS/CSS — UI changes (update build.rs if adding new files)
7. `tests/integration_tests.rs` — test new endpoints
8. `config/app-mappings.yaml` — if identity patterns change
9. Update docs: README.md, ARCHITECTURE.md, this file

## Later Enhancements (Backlog)

### Producer Detection & Naming
- [x] Merge auto-detected producers when user assigns the same name to multiple topics (unify into single app node)
- [ ] Bulk rename: allow renaming all auto-detected producers from a settings panel
- [ ] Export/import producer name mappings (JSON download/upload)
- [ ] Promote user-assigned names to `app-mappings.yaml` entries via API
- [ ] Detect producer identity from message headers (X-Source-App, X-Producer-ID) via consumer sampling
- [ ] ACL-based producer discovery (`kafka-acls --list` → extract principal/client patterns)

### UI & Visualization
- [ ] Drag-to-reorder nodes in Sankey view with localStorage persistence
- [ ] Mini-map navigation for large topologies
- [ ] Topology search/filter: type-ahead to highlight matching nodes
- [ ] Collapse/expand node groups (e.g., group all "order-*" apps)
- [ ] Edge thickness proportional to throughput rate
- [ ] Animated flow particles along edges to show data movement direction
- [ ] Full-screen mode for presentations

### Detail Panel
- [ ] Per-partition lag breakdown in consumer detail (heatmap with real data)
- [ ] Consumer group member list with host/client info
- [ ] Topic configuration display (retention, cleanup policy, compression)
- [ ] Historical rate chart (last 5/15/30 min) replacing placeholder sparklines
- [ ] Notes/annotations: user-added notes on any node, persisted to localStorage

### Alerts & Monitoring
- [ ] Configurable lag threshold alerts (visual + optional Slack webhook)
- [ ] Throughput anomaly detection (sudden rate drops/spikes)
- [ ] Consumer group state monitoring (rebalancing, dead, empty)
- [ ] Topic growth alerts (partition count changes, unexpected new topics)

# KafkaWorkflow — Development Plan

## Phase 1 — MVP (Complete ✓)

### Backend
- [x] Config: CLI args + env vars (Kafka, JMX, SASL/SSL, server, layout)
- [x] Error handling: KfwError enum with actix ResponseError
- [x] Models: TopologyGraph, nodes, edges, WsMessage protocol, AppMappingConfig
- [x] Kafka AdminClient: topics, consumer groups, members, lag computation
- [x] JMX scraper: per-topic rates, per-client produce/fetch rates via Jolokia
- [x] Identity resolution: glob-pattern app-mappings.yaml, suffix stripping, fallback chain
- [x] Topology aggregator: graph construction from AdminClient + JMX data
- [x] REST API: /api/topology, /api/metrics/{app_id}, /api/health, /api/config
- [x] WebSocket: upgrade, initial snapshot, broadcast to all clients
- [x] Frontend serving: build.rs assembly, include_str! embedding, catch-all route
- [x] 42 unit tests across all modules

### Frontend
- [x] Sankey flow view: 3-column layout, animated Bezier flows, rate labels, lag badges
- [x] Dashboard grid view: KPI summary cards, app grid, topic grid
- [x] Detail panel: app/topic inspection with metrics, producing/consuming lists
- [x] View switcher: Sankey/Dashboard tabs in topbar
- [x] WebSocket client: auto-reconnect with exponential backoff
- [x] State management: event-based pub/sub (topologyChanged, viewChanged, nodeSelected)
- [x] Dark theme with comprehensive design tokens

### Infrastructure
- [x] Docker: KRaft Kafka + Jolokia + Python traffic simulator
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

### Known Limitations (Acceptable for MVP)
- Sparklines use random placeholder data (no historical metric storage yet)
- Partition lag heatmap uses default green (no per-partition data in panel yet)
- Cluster badge shows "..." (cluster name not fetched)
- Member partition assignments stubbed (rdkafka limitation; lag-based discovery compensates)
- Only `topology_snapshot` WS messages sent (no incremental `metrics_update` or `topology_diff`)
- JMX topic rates distributed evenly across producers/consumers (no per-client breakdown without quotas)

## Phase 2 — Enhanced Metrics

- [ ] Rolling-window metric storage in SQLite (last N minutes of per-edge rates)
- [ ] Real sparklines: serve historical rate data via REST, render in frontend
- [ ] Incremental `metrics_update` WebSocket messages (lightweight number-only updates)
- [ ] `topology_diff` WebSocket messages (add/remove nodes/edges without full snapshot)
- [ ] Per-client-id JMX metrics for producer-to-topic edge attribution
- [ ] Partition-level lag data in the detail panel heatmap
- [ ] Hover-highlight: dim all flows except the hovered one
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
- [ ] Screenshot / export functionality (SVG/PNG export, JSON topology dump)
- [ ] Keyboard shortcuts for navigation

## Phase 5 — Advanced (Future)

- [ ] Schema Registry integration (show message schemas on edges)
- [ ] Prometheus metrics endpoint (`/metrics`) for external alerting
- [ ] Kafka Streams topology overlay (processor nodes)
- [ ] Connect connector discovery
- [ ] Historical playback (time slider over rolling window)

## Testing Plan

### Unit Tests (42 existing)
- Config validation and credential redaction
- Error type status codes and conversions
- Model serialization roundtrips
- JMX MBean name parsing
- Identity resolution (all fallback levels)
- Topology graph construction (nodes, edges, lag)
- Topic JMX rate distribution to edges

### Integration Tests (33 existing)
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
7. Stop/start simulator to verify topology updates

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

# KafkaWorkflow — Enhancement TODO

## Phase 2 — Enhanced Metrics (Next)

- [ ] Rolling-window metric storage in SQLite (last N minutes of per-edge rates)
- [ ] Real sparklines: serve historical rate data via REST, render in frontend
- [ ] Incremental `metrics_update` WebSocket messages (lightweight number-only updates)
- [ ] `topology_diff` WebSocket messages (add/remove nodes/edges without full snapshot)
- [ ] Partition-level lag data in the detail panel heatmap
- [ ] Edge width proportional to throughput rate
- [ ] Edge width animation on metric change

## Phase 3 — Additional Views

- [ ] Force-directed graph view (D3-force, exploratory clustering)
- [ ] Pipeline view (left-to-right horizontal flow diagram)
- [ ] Metro map view (subway-style route visualization)
- [ ] Layout switcher expanded to support all views
- [ ] Manual layout mode with localStorage persistence

## Phase 4 — Multi-Cluster & Polish

- [ ] Multi-cluster support: cluster selector dropdown, per-cluster collector instances
- [ ] Message header sampling for producer identity (X-Source-App)
- [ ] ACL-based producer discovery (kafka-acls --list)
- [ ] Topic configuration display (retention, cleanup policy)
- [ ] Dark/light theme toggle
- [x] SVG export functionality (client-side Sankey SVG export with embedded fonts/background/timestamp) ✓ Phase 1.7
- [ ] PNG export (rasterize SVG or html2canvas)
- [ ] JSON topology dump export
- [x] Keyboard shortcuts: Escape key deselects current node ✓ Phase 1.6

## Phase 5 — Advanced (Future)

- [ ] Schema Registry integration (show message schemas on edges)
- [ ] Prometheus metrics endpoint (`/metrics`) for external alerting
- [ ] Kafka Streams topology overlay (processor nodes)
- [ ] Connect connector discovery
- [ ] Historical playback (time slider over rolling window)

## Backlog — Producer Detection & Naming

- [ ] Bulk rename: settings panel to rename all auto-detected producers at once
- [ ] Export/import producer name mappings (JSON download/upload)
- [ ] Promote user-assigned names to `app-mappings.yaml` entries via API
- [ ] Detect producer identity from message headers (X-Source-App, X-Producer-ID) via consumer sampling
- [ ] ACL-based producer discovery (`kafka-acls --list` → extract principal/client patterns)

## Backlog — UI & Visualization

- [ ] Drag-to-reorder nodes in Sankey view with localStorage persistence
- [ ] Mini-map navigation for large topologies
- [ ] Topology search/filter: type-ahead to highlight matching nodes
- [ ] Collapse/expand node groups (e.g., group all "order-*" apps)
- [ ] Animated flow particles along edges to show data movement direction
- [ ] Full-screen mode for presentations

## Backlog — Detail Panel

- [ ] Per-partition lag breakdown in consumer detail (heatmap with real data)
- [ ] Consumer group member list with host/client info
- [ ] Topic configuration display (retention, cleanup policy, compression)
- [ ] Historical rate chart (last 5/15/30 min) replacing placeholder sparklines
- [ ] Notes/annotations: user-added notes on any node, persisted to localStorage

## Backlog — Alerts & Monitoring

- [ ] Configurable lag threshold alerts (visual + optional Slack webhook)
- [ ] Throughput anomaly detection (sudden rate drops/spikes)
- [ ] Consumer group state monitoring (rebalancing, dead, empty)
- [ ] Topic growth alerts (partition count changes, unexpected new topics)

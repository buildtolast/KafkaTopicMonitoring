# KafkaWorkflow

Real-time Kafka topology & throughput visualization dashboard. Discovers producers, consumers, and topics from your Kafka cluster and renders a live directed-graph diagram in the browser.

## Features

- **Live topology visualization** — Sankey flow diagram (producers → topics → consumers) and Dashboard grid view with KPI cards
- **Responsive & zoomable** — SVG scales to any screen resolution; +/- zoom controls (50%-200%) with localStorage persistence
- **Scalable to large topologies** — scrollable Sankey view with text truncation for 20+ topics, legend overflow handling
- **Zero external dependencies** — discovers topology from Kafka AdminClient metadata; computes throughput rates from watermark diffs (no JMX/Jolokia needed)
- **Consumer lag tracking** — per-group, per-topic, per-partition lag computation with severity coloring
- **Application identity resolution** — glob-pattern mapping from `client.id`/`group.id` to human-readable names
- **Automatic producer detection** — discovers unmapped producers via watermark activity on orphan topics
- **Sticky producer inventory** — auto-detected producers persist in localStorage across refreshes even when rates drop to zero
- **User-assigned producer names** — rename auto-detected "Unknown" producers from the detail panel; names survive page reloads
- **Consumer/app naming** — rename any consumer or application from the detail panel; custom names persist in localStorage
- **Related producers view** — selecting a consumer shows all producers feeding into its topics in the detail panel
- **Topology export** — writes `topology.txt` with producers, consumers, topics, and data flows; auto-updates only when structure changes
- **Flicker-free live updates** — DocumentFragment double-buffering for atomic DOM swaps (no visible blanking on refresh)
- **Deterministic layout** — stable node positioning with alphabetical sorting (no shuffling between refreshes)
- **WebSocket live updates** — real-time topology snapshots pushed to all connected browsers
- **Startup wizard** — first-launch modal with topology flow logo, broker connection form, and topic selection before the dashboard loads
- **Runtime broker configuration** — change Kafka connections and topic filters from the browser without restarting
- **Keyboard shortcuts** — Escape key deselects the current node
- **Embedded frontend** — single binary with no external static files
- **SASL/SSL support** — PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL with PLAIN/SCRAM authentication

## Quick Start

### With Docker (recommended for first run)

```bash
# Start everything with one command (Kafka + simulator + dashboard)
./run.sh --full

# Or step by step:
docker compose up -d      # Start Kafka broker + traffic simulator
cargo run                  # Build and run the dashboard
open http://localhost:8080 # Open in browser
```

The `run.sh` helper supports three modes:
- `--dev` — `cargo run` only (assumes Kafka is already running)
- `--docker` — `docker compose up -d` + `cargo run`
- `--full` — tears down existing containers + volumes, rebuilds, and starts fresh

The simulator creates 5 topics with producers at varying rates and consumers with intentional lag, giving you a realistic topology within ~10 seconds.

### Without Docker

Point KFW at an existing Kafka cluster:

```bash
# Minimal — topology with watermark-based throughput rates
KAFKA_BOOTSTRAP_SERVERS=broker1:9092,broker2:9092 cargo run

# With SASL authentication
KAFKA_BOOTSTRAP_SERVERS=broker1:9092 \
KAFKA_SECURITY_PROTOCOL=SASL_SSL \
KAFKA_SASL_MECHANISM=SCRAM-SHA-256 \
KAFKA_USERNAME=admin \
KAFKA_PASSWORD=secret \
cargo run
```

## Configuration

All options are available as CLI args or environment variables:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Comma-separated broker list |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | *(none)* | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` |
| `KAFKA_USERNAME` | *(none)* | SASL username |
| `KAFKA_PASSWORD` | *(none)* | SASL password |
| `APP_MAPPING_FILE` | `config/app-mappings.yaml` | Identity mapping config |
| `POLL_INTERVAL_SECS` | `5` | Collection interval (seconds) |
| `ROLLING_WINDOW_MINUTES` | `30` | Metric history retention |
| `SERVER_HOST` | `0.0.0.0` | HTTP bind address |
| `SERVER_PORT` | `8080` | HTTP port |
| `DEFAULT_LAYOUT` | `sankey` | Default view: `sankey` or `dashboard` |
| `RUST_LOG` | `info` | Log level filter |

## Application Identity Mapping

KFW resolves Kafka client metadata to human-readable application names using `config/app-mappings.yaml`:

```yaml
mappings:
  - patterns:
      client_id: "order-svc-*"
    application:
      name: "Order Service"
      team: "commerce"
      color: "#3B82F6"
```

Resolution chain (highest priority first):
1. Explicit mapping file patterns (glob: `*`, `?`, `[abc]`)
2. Consumer `group.id` with common suffix stripping
3. Raw `client.id`

## API Endpoints

| Endpoint | Description |
|---|---|
| `GET /` | Dashboard UI |
| `GET /api/topology` | Full topology graph (JSON) |
| `GET /api/metrics/{app_id}` | Per-app metrics with edges |
| `GET /api/health` | Health check with uptime and counts |
| `GET /api/config` | Safe config subset (no secrets) |
| `GET /api/broker` | Current broker connection info |
| `POST /api/broker` | Change broker connection at runtime |
| `GET /api/topics/available` | List all Kafka topics |
| `POST /api/topics/filter` | Enable/disable topic filtering |
| `GET /ws` | WebSocket for live topology updates |

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for detailed diagrams and data flow.

```
Kafka Cluster          KFW Backend              Browser
┌──────────────┐      ┌──────────────────┐      ┌──────────────┐
│ AdminClient  │─────>│ Collector        │      │ Sankey View  │
│ (groups,     │      │   ↓              │      │              │
│  topics,     │      │ Aggregator  ═══════WS══>│ Dashboard    │
│  offsets,    │      │   ↓              │      │  View        │
│  watermarks) │      │ DashboardState   │      │              │
│              │      │                  ├─REST─>│ Detail Panel │
│              │      │ REST API         │      │              │
└──────────────┘      └──────────────────┘      └──────────────┘
```

Throughput rates are computed from high watermark diffs between successive polls — no JMX or Jolokia required.

## Building

```bash
# Development
cargo build
cargo test          # 98 tests (64 unit + 34 integration)

# Release
cargo build --release
./target/release/kfw
```

Requires Rust 1.75+ and librdkafka (bundled via `rdkafka` cmake-build feature).

## Docker Development Environment

```bash
docker compose up -d      # Start Kafka (KRaft mode) + traffic simulator
docker compose logs -f     # Watch simulator output
docker compose down -v     # Tear down + remove volumes
```

The environment includes:
- **Kafka broker** — KRaft mode (no ZooKeeper), port 9092
- **Traffic simulator** — 5 producers, 4 consumer groups, 5 topics with realistic rates and intentional lag

## Project Structure

```
src/
  main.rs                     Server bootstrap, routing
  config.rs                   CLI args + env vars (clap)
  models.rs                   All types: topology, WS protocol, mappings
  error.rs                    KfwError enum
  collector/
    mod.rs                    Background poll loop
    admin_client.rs           Kafka AdminClient + watermark rate computation
  aggregator/
    mod.rs                    Aggregation entry point
    topology.rs               Graph construction algorithm (7 steps)
    identity.rs               App identity resolution
  api/
    routes.rs                 REST endpoints
    broker.rs                 Broker connection & topic filter APIs
    websocket.rs              WebSocket broadcast
  frontend/
    mod.rs                    Embedded HTML serving
    shell_head/mid/foot.html  HTML shell fragments
    styles/*.css              10 CSS modules (incl. broker, wizard)
    js/*.js                   10 JS modules (incl. broker, wizard)
config/
  app-mappings.yaml           Identity mapping config
docker/
  kafka.Dockerfile            Kafka broker image
  simulator/                  Python traffic generator
tests/
  integration_tests.rs        Integration tests
```

## License

MIT

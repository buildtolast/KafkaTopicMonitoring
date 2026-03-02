# KafkaWorkflow

Real-time Kafka topology & throughput visualization dashboard. Discovers producers, consumers, and topics from your Kafka cluster and renders a live directed-graph diagram in the browser.

## Features

- **Live topology visualization** — Sankey flow diagram (producers → topics → consumers) and Dashboard grid view with KPI cards
- **Scalable to large topologies** — scrollable Sankey view with text truncation for 20+ topics, legend overflow handling
- **Zero application changes** — discovers topology from Kafka AdminClient metadata + Jolokia JMX metrics
- **Consumer lag tracking** — per-group, per-topic, per-partition lag computation with severity coloring
- **Application identity resolution** — glob-pattern mapping from `client.id`/`group.id` to human-readable names
- **Deterministic layout** — stable node positioning with alphabetical sorting (no shuffling between refreshes)
- **WebSocket live updates** — real-time topology snapshots pushed to all connected browsers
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
# Minimal — Kafka only (topology without throughput metrics)
KAFKA_BOOTSTRAP_SERVERS=broker1:9092,broker2:9092 cargo run

# With JMX metrics (requires Jolokia on brokers)
KAFKA_BOOTSTRAP_SERVERS=broker1:9092 \
KAFKA_JMX_ENDPOINTS=broker1:8778,broker2:8778 \
cargo run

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
| `KAFKA_JMX_ENDPOINTS` | *(none)* | Jolokia endpoints (host:port) for throughput metrics |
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
| `GET /ws` | WebSocket for live topology updates |

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for detailed diagrams and data flow.

```
Kafka Cluster          KFW Backend              Browser
┌──────────────┐      ┌──────────────────┐      ┌──────────────┐
│ AdminClient  │─────>│ Collector        │      │ Sankey View  │
│ (groups,     │      │   ↓              │      │              │
│  topics,     │      │ Aggregator  ═══════WS══>│ Dashboard    │
│  offsets)    │      │   ↓              │      │  View        │
│              │      │ DashboardState   │      │              │
│ Jolokia JMX │─────>│                  ├─REST─>│ Detail Panel │
│ (rates)     │      │ REST API         │      │              │
└──────────────┘      └──────────────────┘      └──────────────┘
```

## Building

```bash
# Development
cargo build
cargo test          # 75 tests (42 unit + 33 integration)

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
- **Kafka broker** — KRaft mode (no ZooKeeper), Jolokia on port 8778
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
    admin_client.rs           Kafka AdminClient wrapper
    jmx_scraper.rs            Jolokia JMX metric scraper
  aggregator/
    mod.rs                    Aggregation entry point
    topology.rs               Graph construction algorithm
    identity.rs               App identity resolution
  api/
    routes.rs                 REST endpoints
    websocket.rs              WebSocket broadcast
  frontend/
    mod.rs                    Embedded HTML serving
    shell_head/mid/foot.html  HTML shell fragments
    styles/*.css              8 CSS modules
    js/*.js                   8 JS modules
config/
  app-mappings.yaml           Identity mapping config
docker/
  kafka.Dockerfile            Kafka + Jolokia image
  simulator/                  Python traffic generator
tests/
  integration_tests.rs        Integration tests
```

## License

MIT

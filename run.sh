#!/usr/bin/env bash
# ============================================================================
# KafkaWorkflow — run.sh
# ============================================================================
# Usage:
#   ./run.sh                      # Run with defaults (localhost:9092, port 8080)
#   ./run.sh --full               # Full stack: Docker (Kafka + Simulator) + App
#   ./run.sh --docker             # Docker only: Kafka + Simulator (no app)
#   ./run.sh --confluent          # Connect to Confluent Cloud (prompts for credentials)
#   ./run.sh --stop               # Stop whatever was started (auto-detects mode)
#   ./run.sh --test               # Run all tests (unit + integration)
#   ./run.sh --help               # Show this help
# ============================================================================

set -euo pipefail

# ── Kafka ────────────────────────────────────────────────────────────────────
export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"

# ── JMX (optional — enables throughput metrics) ──────────────────────────────
# export KAFKA_JMX_ENDPOINTS="localhost:8778"

# ── Server ───────────────────────────────────────────────────────────────────
export SERVER_HOST="${SERVER_HOST:-127.0.0.1}"
export SERVER_PORT="${SERVER_PORT:-8080}"

# ── Application Identity ─────────────────────────────────────────────────────
export APP_MAPPING_FILE="${APP_MAPPING_FILE:-config/app-mappings.yaml}"

# ── Collection ───────────────────────────────────────────────────────────────
export POLL_INTERVAL_SECS="${POLL_INTERVAL_SECS:-5}"
export ROLLING_WINDOW_MINUTES="${ROLLING_WINDOW_MINUTES:-30}"

# ── Layout ───────────────────────────────────────────────────────────────────
export DEFAULT_LAYOUT="${DEFAULT_LAYOUT:-sankey}"

# ── SASL / SSL Authentication (optional — for Confluent Cloud, etc.) ─────────
# export KAFKA_SECURITY_PROTOCOL="SASL_SSL"        # SASL_SSL | SASL_PLAINTEXT | SSL
# export KAFKA_SASL_MECHANISM="PLAIN"               # PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512
# export KAFKA_USERNAME="<your-api-key>"
# export KAFKA_PASSWORD="<your-api-secret>"

# ── Logging ──────────────────────────────────────────────────────────────────
export RUST_LOG="${RUST_LOG:-info}"

# ============================================================================

print_help() {
    echo "KafkaWorkflow — Kafka Topology & Throughput Visualization"
    echo ""
    echo "Usage:"
    echo "  ./run.sh                Run from source with cargo (default)"
    echo "  ./run.sh --full         Full stack: Docker (Kafka + Simulator) then run app"
    echo "  ./run.sh --docker       Docker only: start Kafka + Simulator (no app)"
    echo "  ./run.sh --confluent    Connect to Confluent Cloud (prompts for credentials)"
    echo "  ./run.sh --stop         Stop whatever was started (auto-detects mode)"
    echo "  ./run.sh --test         Run all tests (unit + integration)"
    echo "  ./run.sh --release      Build and run in release mode"
    echo "  ./run.sh --help         Show this help"
    echo ""
    echo "Environment Variables:"
    echo "  KAFKA_BOOTSTRAP_SERVERS    Kafka broker addresses          (default: localhost:9092)"
    echo "  KAFKA_JMX_ENDPOINTS        Jolokia JMX endpoints host:port (default: none)"
    echo "  KAFKA_SECURITY_PROTOCOL    Security protocol               (PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL)"
    echo "  KAFKA_SASL_MECHANISM       SASL mechanism                  (PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512)"
    echo "  KAFKA_USERNAME             SASL username / API Key"
    echo "  KAFKA_PASSWORD             SASL password / API Secret"
    echo "  APP_MAPPING_FILE           Identity mapping YAML           (default: config/app-mappings.yaml)"
    echo "  POLL_INTERVAL_SECS         Collection interval (seconds)   (default: 5)"
    echo "  ROLLING_WINDOW_MINUTES     Metric history retention (min)  (default: 30)"
    echo "  SERVER_HOST                Server bind host                (default: 127.0.0.1)"
    echo "  SERVER_PORT                Server bind port                (default: 8080)"
    echo "  DEFAULT_LAYOUT             Default view: sankey|dashboard  (default: sankey)"
    echo "  RUST_LOG                   Log level                       (default: info)"
    echo ""
    echo "Examples:"
    echo "  ./run.sh --full                                    # Easiest first run"
    echo "  KAFKA_BOOTSTRAP_SERVERS=broker:9092 ./run.sh       # External Kafka"
    echo "  KAFKA_JMX_ENDPOINTS=broker:8778 ./run.sh           # With JMX metrics"
    echo "  DEFAULT_LAYOUT=dashboard ./run.sh                  # Start in dashboard view"
    echo "  RUST_LOG=debug ./run.sh                            # Verbose logging"
}

print_config() {
    echo "┌───────────────────────────────────────────────────────────┐"
    echo "│  KafkaWorkflow                                            │"
    echo "├───────────────────────────────────────────────────────────┤"
    echo "│  Brokers:        ${KAFKA_BOOTSTRAP_SERVERS}"
    echo "│  JMX:            ${KAFKA_JMX_ENDPOINTS:-none}"
    echo "│  Server:         ${SERVER_HOST}:${SERVER_PORT}"
    echo "│  Layout:         ${DEFAULT_LAYOUT}"
    echo "│  Poll Interval:  ${POLL_INTERVAL_SECS}s"
    echo "│  Mappings:       ${APP_MAPPING_FILE}"
    echo "│  Auth:           ${KAFKA_SECURITY_PROTOCOL:-PLAINTEXT}"
    echo "│  Log Level:      ${RUST_LOG}"
    echo "└───────────────────────────────────────────────────────────┘"
    echo ""
    echo "  Dashboard: http://${SERVER_HOST}:${SERVER_PORT}"
    echo ""
}

run_cargo() {
    print_config

    ARGS=(
        "--kafka-bootstrap-servers" "${KAFKA_BOOTSTRAP_SERVERS}"
        "--server-host" "${SERVER_HOST}"
        "--server-port" "${SERVER_PORT}"
        "--app-mapping-file" "${APP_MAPPING_FILE}"
        "--poll-interval-secs" "${POLL_INTERVAL_SECS}"
        "--rolling-window-minutes" "${ROLLING_WINDOW_MINUTES}"
        "--default-layout" "${DEFAULT_LAYOUT}"
    )

    if [[ -n "${KAFKA_JMX_ENDPOINTS:-}" ]]; then
        ARGS+=("--kafka-jmx-endpoints" "${KAFKA_JMX_ENDPOINTS}")
    fi
    if [[ -n "${KAFKA_SECURITY_PROTOCOL:-}" ]]; then
        ARGS+=("--kafka-security-protocol" "${KAFKA_SECURITY_PROTOCOL}")
    fi
    if [[ -n "${KAFKA_SASL_MECHANISM:-}" ]]; then
        ARGS+=("--kafka-sasl-mechanism" "${KAFKA_SASL_MECHANISM}")
    fi
    if [[ -n "${KAFKA_USERNAME:-}" ]]; then
        ARGS+=("--kafka-username" "${KAFKA_USERNAME}")
    fi
    if [[ -n "${KAFKA_PASSWORD:-}" ]]; then
        ARGS+=("--kafka-password" "${KAFKA_PASSWORD}")
    fi

    echo "Starting with: cargo run -- ${ARGS[*]}"
    echo ""
    cargo run -- "${ARGS[@]}"
}

run_release() {
    print_config

    echo "Building release binary..."
    cargo build --release

    ARGS=(
        "--kafka-bootstrap-servers" "${KAFKA_BOOTSTRAP_SERVERS}"
        "--server-host" "${SERVER_HOST}"
        "--server-port" "${SERVER_PORT}"
        "--app-mapping-file" "${APP_MAPPING_FILE}"
        "--poll-interval-secs" "${POLL_INTERVAL_SECS}"
        "--rolling-window-minutes" "${ROLLING_WINDOW_MINUTES}"
        "--default-layout" "${DEFAULT_LAYOUT}"
    )

    if [[ -n "${KAFKA_JMX_ENDPOINTS:-}" ]]; then
        ARGS+=("--kafka-jmx-endpoints" "${KAFKA_JMX_ENDPOINTS}")
    fi
    if [[ -n "${KAFKA_SECURITY_PROTOCOL:-}" ]]; then
        ARGS+=("--kafka-security-protocol" "${KAFKA_SECURITY_PROTOCOL}")
    fi
    if [[ -n "${KAFKA_SASL_MECHANISM:-}" ]]; then
        ARGS+=("--kafka-sasl-mechanism" "${KAFKA_SASL_MECHANISM}")
    fi
    if [[ -n "${KAFKA_USERNAME:-}" ]]; then
        ARGS+=("--kafka-username" "${KAFKA_USERNAME}")
    fi
    if [[ -n "${KAFKA_PASSWORD:-}" ]]; then
        ARGS+=("--kafka-password" "${KAFKA_PASSWORD}")
    fi

    echo "Starting release binary..."
    echo ""
    ./target/release/kfw "${ARGS[@]}"
}

run_full() {
    echo "Tearing down existing environment (clearing all topics & data)..."
    docker compose down -v 2>/dev/null || true
    echo ""
    echo "Starting fresh Docker environment (Kafka + Simulator)..."
    echo ""
    docker compose up -d --build
    echo ""

    # Wait for Kafka to be healthy
    echo "Waiting for Kafka to be healthy..."
    local attempts=0
    while [[ $attempts -lt 30 ]]; do
        if docker compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
            echo "Kafka is ready."
            break
        fi
        attempts=$((attempts + 1))
        sleep 2
    done

    if [[ $attempts -ge 30 ]]; then
        echo "Warning: Kafka health check timed out, starting app anyway..."
    fi

    echo ""

    # Point at the Docker Kafka + Jolokia
    export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
    export KAFKA_JMX_ENDPOINTS="localhost:8778"

    run_cargo
}

run_docker() {
    echo "Starting Docker environment (Kafka + Simulator)..."
    echo ""
    docker compose up -d --build
    echo ""
    echo "Kafka:     localhost:9092"
    echo "Jolokia:   http://localhost:8778/jolokia/"
    echo "Simulator: running (5 producers, 4 consumers)"
    echo ""
    echo "To run the dashboard:"
    echo "  KAFKA_BOOTSTRAP_SERVERS=localhost:9092 KAFKA_JMX_ENDPOINTS=localhost:8778 ./run.sh"
    echo ""
    echo "Logs:  docker compose logs -f"
    echo "Stop:  ./run.sh --stop"
}

run_confluent() {
    if [[ -z "${KAFKA_BOOTSTRAP_SERVERS:-}" || "${KAFKA_BOOTSTRAP_SERVERS}" == "localhost:9092" ]]; then
        read -rp "Confluent bootstrap server (e.g. pkc-xxxxx.us-east-1.aws.confluent.cloud:9092): " KAFKA_BOOTSTRAP_SERVERS
        export KAFKA_BOOTSTRAP_SERVERS
    fi
    if [[ -z "${KAFKA_USERNAME:-}" ]]; then
        read -rp "API Key: " KAFKA_USERNAME
        export KAFKA_USERNAME
    fi
    if [[ -z "${KAFKA_PASSWORD:-}" ]]; then
        read -rsp "API Secret: " KAFKA_PASSWORD
        echo ""
        export KAFKA_PASSWORD
    fi

    export KAFKA_SECURITY_PROTOCOL="SASL_SSL"
    export KAFKA_SASL_MECHANISM="PLAIN"

    # No JMX for Confluent Cloud (managed service)
    unset KAFKA_JMX_ENDPOINTS 2>/dev/null || true

    echo ""
    echo "Note: JMX metrics are unavailable on Confluent Cloud (managed brokers)."
    echo "      Topology will show consumer groups and lag, but no throughput rates."
    echo ""

    run_cargo
}

run_test() {
    echo "Running all tests..."
    echo ""
    cargo test
    echo ""
    echo "All tests passed."
}

run_stop() {
    local stopped=0

    # Check for Docker compose
    local compose_ps
    compose_ps=$(docker compose ps -q 2>/dev/null || true)
    if [[ -n "$compose_ps" ]]; then
        echo "Stopping Docker environment (Kafka + Simulator)..."
        docker compose down
        stopped=1
    fi

    # Check for cargo/binary process on the configured port
    local port_pid
    port_pid=$(lsof -ti :"${SERVER_PORT}" 2>/dev/null || true)
    if [[ -n "$port_pid" ]]; then
        echo "Stopping process on port ${SERVER_PORT} (PID: ${port_pid})..."
        kill $port_pid 2>/dev/null || true
        sleep 2
        # Force kill if still alive
        local remaining
        remaining=$(lsof -ti :"${SERVER_PORT}" 2>/dev/null || true)
        if [[ -n "$remaining" ]]; then
            echo "Force stopping remaining processes..."
            kill -9 $remaining 2>/dev/null || true
        fi
        stopped=1
    fi

    if [[ $stopped -eq 0 ]]; then
        echo "No running instances found."
    else
        echo ""
        echo "Stopped."
    fi
}

# ── Parse arguments ─────────────────────────────────────────────────────────

MODE=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --full)       MODE="full"; shift ;;
        --docker)     MODE="docker"; shift ;;
        --confluent)  MODE="confluent"; shift ;;
        --stop)       MODE="stop"; shift ;;
        --test)       MODE="test"; shift ;;
        --release)    MODE="release"; shift ;;
        --help|-h)    MODE="help"; shift ;;
        *)
            echo "Unknown option: $1"
            echo "Run ./run.sh --help for usage"
            exit 1 ;;
    esac
done

# ── Main ─────────────────────────────────────────────────────────────────────

case "${MODE}" in
    full)       run_full ;;
    docker)     run_docker ;;
    confluent)  run_confluent ;;
    stop)       run_stop ;;
    test)       run_test ;;
    release)    run_release ;;
    help)       print_help ;;
    *)          run_cargo ;;
esac

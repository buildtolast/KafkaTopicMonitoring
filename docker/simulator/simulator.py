#!/usr/bin/env python3
"""
KafkaWorkflow Traffic Simulator

Generates realistic Kafka producer/consumer traffic across multiple topics
to exercise the KFW dashboard. Simulates 13 applications with varying rates
and intentional consumer lag across 20 topics.

Topology (20 topics, 13 apps):
  order-service        →  orders (~500/s), order-events (~300/s)
  payment-service      →  payments (~200/s)
  inventory-service    →  inventory-updates (~150/s)
  notification-svc     →  notifications (~80/s)
  user-service         →  user-events (~250/s)
  shipping-service     →  shipping-updates (~120/s), returns (~40/s)
  cart-service         →  cart-events (~350/s)
  search-service       →  search-index (~180/s)
  fraud-detection      →  fraud-checks (~90/s)
  loyalty-service      →  loyalty-points (~60/s)
  recommendation-svc   →  recommendations (~100/s)
  audit-service        →  audit-log (~200/s)
  platform-metrics     →  metrics-stream (~300/s)

  payment-processor    ←  orders (fast)
  inventory-manager    ←  orders, order-events (medium, some lag)
  analytics-engine     ←  orders, payments, inventory-updates, user-events, metrics-stream (slow, builds lag)
  notification-sender  ←  order-events, notifications, shipping-updates
  shipping-processor   ←  orders, returns, cart-events (medium)
  fraud-analyzer       ←  payments, cart-events, user-events (medium lag)
  search-indexer       ←  inventory-updates, pricing-updates, reviews (fast)
  loyalty-processor    ←  orders, payments, loyalty-points (medium)
  recommendation-eng   ←  user-events, cart-events, reviews, search-index (slow, builds lag)
  audit-collector      ←  orders, payments, user-events, audit-log, fraud-checks (fast)
"""

import json
import os
import signal
import sys
import threading
import time
import random
import uuid
from datetime import datetime

from confluent_kafka import Producer, Consumer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

# ─── Configuration ───────────────────────────────────────────────────────────

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
STARTUP_DELAY = int(os.environ.get("STARTUP_DELAY", "15"))
RATE_JITTER = float(os.environ.get("RATE_JITTER", "0.15"))  # ±15% rate variation

shutdown = threading.Event()


# ─── Topic definitions (20 topics) ──────────────────────────────────────────

TOPICS = {
    # Commerce core
    "orders":              {"partitions": 6, "replication": 1},
    "payments":            {"partitions": 4, "replication": 1},
    "order-events":        {"partitions": 6, "replication": 1},
    "cart-events":         {"partitions": 4, "replication": 1},
    "returns":             {"partitions": 3, "replication": 1},
    # Inventory & catalog
    "inventory-updates":   {"partitions": 4, "replication": 1},
    "pricing-updates":     {"partitions": 3, "replication": 1},
    "warehouse-events":    {"partitions": 3, "replication": 1},
    # User & engagement
    "user-events":         {"partitions": 6, "replication": 1},
    "notifications":       {"partitions": 3, "replication": 1},
    "reviews":             {"partitions": 3, "replication": 1},
    "loyalty-points":      {"partitions": 3, "replication": 1},
    # Fulfillment
    "shipping-updates":    {"partitions": 4, "replication": 1},
    # Intelligence
    "search-index":        {"partitions": 4, "replication": 1},
    "recommendations":     {"partitions": 3, "replication": 1},
    "fraud-checks":        {"partitions": 3, "replication": 1},
    # Platform
    "audit-log":           {"partitions": 4, "replication": 1},
    "metrics-stream":      {"partitions": 6, "replication": 1},
    "email-outbox":        {"partitions": 3, "replication": 1},
    "customer-support":    {"partitions": 3, "replication": 1},
}


# ─── Producer definitions (20 streams across 13 apps) ──────────────────────

PRODUCERS = [
    # order-service → orders, order-events
    {"client_id": "order-svc-001",        "topic": "orders",            "base_rate": 500, "msg_size": 256},
    {"client_id": "order-svc-001",        "topic": "order-events",      "base_rate": 300, "msg_size": 180},
    # payment-service → payments
    {"client_id": "payment-svc-001",      "topic": "payments",          "base_rate": 200, "msg_size": 320},
    # inventory-service → inventory-updates, pricing-updates, warehouse-events
    {"client_id": "inventory-svc-001",    "topic": "inventory-updates", "base_rate": 150, "msg_size": 200},
    {"client_id": "inventory-svc-001",    "topic": "pricing-updates",   "base_rate": 70,  "msg_size": 140},
    {"client_id": "inventory-svc-001",    "topic": "warehouse-events",  "base_rate": 45,  "msg_size": 160},
    # notification-svc → notifications, email-outbox
    {"client_id": "notification-svc-001", "topic": "notifications",     "base_rate": 80,  "msg_size": 140},
    {"client_id": "notification-svc-001", "topic": "email-outbox",      "base_rate": 55,  "msg_size": 280},
    # user-service → user-events, reviews
    {"client_id": "user-svc-001",         "topic": "user-events",       "base_rate": 250, "msg_size": 200},
    {"client_id": "user-svc-001",         "topic": "reviews",           "base_rate": 35,  "msg_size": 350},
    # shipping-service → shipping-updates, returns
    {"client_id": "shipping-svc-001",     "topic": "shipping-updates",  "base_rate": 120, "msg_size": 220},
    {"client_id": "shipping-svc-001",     "topic": "returns",           "base_rate": 40,  "msg_size": 250},
    # cart-service → cart-events
    {"client_id": "cart-svc-001",         "topic": "cart-events",       "base_rate": 350, "msg_size": 180},
    # search-service → search-index
    {"client_id": "search-svc-001",       "topic": "search-index",      "base_rate": 180, "msg_size": 160},
    # fraud-detection → fraud-checks
    {"client_id": "fraud-svc-001",        "topic": "fraud-checks",      "base_rate": 90,  "msg_size": 240},
    # loyalty-service → loyalty-points
    {"client_id": "loyalty-svc-001",      "topic": "loyalty-points",    "base_rate": 60,  "msg_size": 150},
    # recommendation-svc → recommendations
    {"client_id": "recommend-svc-001",    "topic": "recommendations",   "base_rate": 100, "msg_size": 300},
    # audit-service → audit-log
    {"client_id": "audit-svc-001",        "topic": "audit-log",         "base_rate": 200, "msg_size": 180},
    # platform-metrics → metrics-stream, customer-support
    {"client_id": "platform-svc-001",     "topic": "metrics-stream",    "base_rate": 300, "msg_size": 120},
    {"client_id": "platform-svc-001",     "topic": "customer-support",  "base_rate": 25,  "msg_size": 400},
]


# ─── Consumer definitions (10 groups with varying speeds) ──────────────────

CONSUMERS = [
    # Fast consumers (keep up perfectly)
    {
        "group_id": "payment-processor-group",
        "client_id": "payment-svc-consumer-001",
        "topics": ["orders"],
        "speed": 1.0,
    },
    {
        "group_id": "notification-sender-group",
        "client_id": "notification-svc-consumer-001",
        "topics": ["order-events", "notifications", "shipping-updates"],
        "speed": 1.0,
    },
    {
        "group_id": "search-indexer-group",
        "client_id": "search-svc-consumer-001",
        "topics": ["inventory-updates", "pricing-updates", "reviews"],
        "speed": 1.0,
    },
    {
        "group_id": "audit-collector-group",
        "client_id": "audit-svc-consumer-001",
        "topics": ["orders", "payments", "user-events", "audit-log", "fraud-checks"],
        "speed": 1.0,
    },
    # Medium consumers (slight lag)
    {
        "group_id": "inventory-manager-group",
        "client_id": "inventory-svc-consumer-001",
        "topics": ["orders", "order-events"],
        "speed": 0.85,
    },
    {
        "group_id": "shipping-processor-group",
        "client_id": "shipping-svc-consumer-001",
        "topics": ["orders", "returns", "cart-events"],
        "speed": 0.80,
    },
    {
        "group_id": "fraud-analyzer-group",
        "client_id": "fraud-svc-consumer-001",
        "topics": ["payments", "cart-events", "user-events"],
        "speed": 0.75,
    },
    {
        "group_id": "loyalty-processor-group",
        "client_id": "loyalty-svc-consumer-001",
        "topics": ["orders", "payments", "loyalty-points"],
        "speed": 0.82,
    },
    # Slow consumers (build significant lag)
    {
        "group_id": "analytics-engine-group",
        "client_id": "analytics-consumer-001",
        "topics": ["orders", "payments", "inventory-updates", "user-events", "metrics-stream"],
        "speed": 0.55,
    },
    {
        "group_id": "recommendation-engine-group",
        "client_id": "recommend-svc-consumer-001",
        "topics": ["user-events", "cart-events", "reviews", "search-index"],
        "speed": 0.50,
    },
]


# ─── Helpers ─────────────────────────────────────────────────────────────────

def log(msg):
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    print(f"[{ts}] {msg}", flush=True)


def make_message(topic, size):
    """Generate a realistic-looking JSON message."""
    payload = {
        "id": str(uuid.uuid4())[:8],
        "topic": topic,
        "ts": int(time.time() * 1000),
        "data": "x" * max(0, size - 80),
    }
    return json.dumps(payload).encode("utf-8")


def jittered_rate(base_rate):
    """Return a rate with random ±RATE_JITTER variation."""
    factor = 1.0 + random.uniform(-RATE_JITTER, RATE_JITTER)
    return max(1.0, base_rate * factor)


# ─── Topic creation ──────────────────────────────────────────────────────────

def wait_for_kafka():
    """Wait for Kafka broker to be available."""
    log(f"Waiting {STARTUP_DELAY}s for Kafka at {BOOTSTRAP}...")
    time.sleep(STARTUP_DELAY)

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    for attempt in range(30):
        try:
            metadata = admin.list_topics(timeout=5)
            broker_count = len(metadata.brokers)
            log(f"Kafka ready — {broker_count} broker(s) found")
            return admin
        except Exception as e:
            log(f"Kafka not ready (attempt {attempt + 1}): {e}")
            time.sleep(2)

    log("ERROR: Could not connect to Kafka after 30 attempts")
    sys.exit(1)


def create_topics(admin):
    """Create topics if they don't already exist."""
    existing = set(admin.list_topics(timeout=10).topics.keys())
    new_topics = []

    for name, cfg in TOPICS.items():
        if name in existing:
            log(f"  Topic '{name}' already exists")
        else:
            new_topics.append(
                NewTopic(
                    name,
                    num_partitions=cfg["partitions"],
                    replication_factor=cfg["replication"],
                )
            )

    if new_topics:
        log(f"Creating {len(new_topics)} topics...")
        futures = admin.create_topics(new_topics, operation_timeout=15)
        for topic_name, future in futures.items():
            try:
                future.result()
                log(f"  Created topic '{topic_name}'")
            except Exception as e:
                log(f"  Failed to create '{topic_name}': {e}")
    else:
        log("All topics already exist")

    # Brief wait for topic metadata to propagate
    time.sleep(2)


# ─── Producer thread ─────────────────────────────────────────────────────────

def delivery_callback(err, msg):
    if err:
        # Silently count errors (don't spam logs)
        pass


def producer_thread(config):
    """Continuously produce messages to a topic at the configured rate."""
    client_id = config["client_id"]
    topic = config["topic"]
    base_rate = config["base_rate"]
    msg_size = config["msg_size"]

    p = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": client_id,
        "linger.ms": 50,
        "batch.num.messages": 500,
        "queue.buffering.max.messages": 100000,
        "compression.type": "snappy",
    })

    log(f"Producer started: {client_id} → {topic} @ ~{base_rate} msg/s")

    sent = 0
    last_report = time.time()

    while not shutdown.is_set():
        # Vary rate each second
        current_rate = jittered_rate(base_rate)
        interval = 1.0 / current_rate
        batch_start = time.time()

        # Produce for ~1 second
        batch_count = int(current_rate)
        for _ in range(batch_count):
            if shutdown.is_set():
                break
            try:
                p.produce(
                    topic,
                    value=make_message(topic, msg_size),
                    callback=delivery_callback,
                )
                sent += 1
            except BufferError:
                p.poll(0.1)

        p.poll(0)

        # Report every 10 seconds
        now = time.time()
        if now - last_report >= 10:
            log(f"  [{client_id} → {topic}] sent={sent}, rate≈{batch_count}/s")
            last_report = now

        # Sleep remainder of the second
        elapsed = time.time() - batch_start
        if elapsed < 1.0:
            time.sleep(1.0 - elapsed)

    p.flush(10)
    log(f"Producer stopped: {client_id} → {topic} (total sent: {sent})")


# ─── Consumer thread ─────────────────────────────────────────────────────────

def consumer_thread(config):
    """Consume messages from subscribed topics at a controlled speed."""
    group_id = config["group_id"]
    client_id = config["client_id"]
    topics = config["topics"]
    speed = config["speed"]

    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group_id,
        "client.id": client_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 3000,
        "session.timeout.ms": 30000,
        "max.poll.interval.ms": 60000,
        "fetch.min.bytes": 1024,
    })

    c.subscribe(topics)
    log(f"Consumer started: {group_id} ({client_id}) ← {topics} @ speed={speed}")

    consumed = 0
    last_report = time.time()

    while not shutdown.is_set():
        msg = c.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            log(f"  Consumer error [{group_id}]: {msg.error()}")
            continue

        consumed += 1

        # Simulate processing delay based on speed factor
        # speed=1.0 → no delay, speed=0.5 → 1ms delay per message
        if speed < 1.0:
            delay = (1.0 - speed) * 0.002  # up to 2ms per message
            time.sleep(delay)

        # Report every 10 seconds
        now = time.time()
        if now - last_report >= 10:
            log(f"  [{group_id}] consumed={consumed}")
            last_report = now

    c.close()
    log(f"Consumer stopped: {group_id} (total consumed: {consumed})")


# ─── Main ────────────────────────────────────────────────────────────────────

def handle_signal(signum, frame):
    log(f"Received signal {signum}, shutting down...")
    shutdown.set()


def main():
    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    log("=" * 60)
    log("KafkaWorkflow Traffic Simulator")
    log(f"  {len(TOPICS)} topics, {len(PRODUCERS)} producer streams, {len(CONSUMERS)} consumer groups")
    log("=" * 60)

    # Wait for Kafka and create topics
    admin = wait_for_kafka()
    create_topics(admin)

    threads = []

    # Start producer threads
    for cfg in PRODUCERS:
        t = threading.Thread(
            target=producer_thread,
            args=(cfg,),
            name=f"producer-{cfg['client_id']}-{cfg['topic']}",
            daemon=True,
        )
        threads.append(t)
        t.start()
        time.sleep(0.3)  # stagger starts (shorter delay for more producers)

    # Brief pause before consumers start (let some messages accumulate)
    log("Waiting 5s before starting consumers (building initial backlog)...")
    time.sleep(5)

    # Start consumer threads
    for cfg in CONSUMERS:
        t = threading.Thread(
            target=consumer_thread,
            args=(cfg,),
            name=f"consumer-{cfg['group_id']}",
            daemon=True,
        )
        threads.append(t)
        t.start()
        time.sleep(0.3)  # stagger starts

    log("")
    log("All producers and consumers running.")
    log(f"  Producers: {len(PRODUCERS)} streams across {len(set(p['client_id'] for p in PRODUCERS))} apps")
    log(f"  Consumers: {len(CONSUMERS)} groups")
    log(f"  Topics: {len(TOPICS)} ({', '.join(TOPICS.keys())})")
    log("")
    log("Dashboard should show topology within ~10 seconds.")
    log("Press Ctrl+C to stop.")
    log("")

    # Wait forever (or until signal)
    while not shutdown.is_set():
        shutdown.wait(5.0)

    log("Shutting down — waiting for threads to finish...")
    for t in threads:
        t.join(timeout=10)

    log("Simulator stopped.")


if __name__ == "__main__":
    main()

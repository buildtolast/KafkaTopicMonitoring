#!/bin/bash
# Custom entrypoint for cp-kafka with Jolokia.
#
# Instead of using -javaagent (which causes BindException when kafka-storage
# format and the broker both try to load it), we start the broker normally
# then dynamically attach Jolokia to the running JVM.

set -e

# Clear KAFKA_OPTS so the -javaagent is NOT loaded at JVM startup
export KAFKA_OPTS=""

# Start the standard cp-kafka entrypoint in the background
/etc/confluent/docker/run &
KAFKA_PID=$!

# Wait for the broker to be ready (JVM must be up for dynamic attach)
echo "===> Waiting for Kafka broker JVM to start..."
sleep 15

# Dynamically attach Jolokia to the running broker JVM
echo "===> Attaching Jolokia agent to broker (PID=$KAFKA_PID)..."
java -jar /opt/jolokia/jolokia-jvm.jar \
  --port 7778 \
  --host 0.0.0.0 \
  --agentContext /jolokia \
  start "$KAFKA_PID" 2>&1 || echo "WARNING: Jolokia dynamic attach failed"

# Wait for the broker to exit
wait $KAFKA_PID

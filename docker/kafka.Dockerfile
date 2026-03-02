# Kafka broker for KafkaWorkflow development
FROM confluentinc/cp-kafka:7.7.1

# No additional dependencies needed — rates are computed from watermark diffs
# by the KFW backend (no JMX/Jolokia required).

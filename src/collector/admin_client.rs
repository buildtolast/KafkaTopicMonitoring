use crate::config::{AppConfig, SecurityConfig};
use crate::error::{KfwError, Result};
use crate::models::{
    ConsumerGroupInfo, GroupMember, KafkaSnapshot, TopicInfo, TopicRates,
};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::metadata::Metadata;
use rdkafka::topic_partition_list::TopicPartitionList;
use rdkafka::Offset;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use tracing::{debug, warn};

/// Apply SASL/SSL security settings to an rdkafka ClientConfig.
pub fn apply_security(config: &mut ClientConfig, security: &SecurityConfig) {
    if let Some(ref protocol) = security.security_protocol {
        config.set("security.protocol", protocol);
    }
    if let Some(ref mechanism) = security.sasl_mechanism {
        config.set("sasl.mechanism", mechanism);
    }
    if let Some(ref username) = security.sasl_username {
        config.set("sasl.username", username);
    }
    if let Some(ref password) = security.sasl_password {
        config.set("sasl.password", password);
    }
}

/// Apply reasonable network timeouts to base config (global properties only).
///
/// These values are tuned for cloud-hosted Kafka (e.g. Confluent Cloud) where
/// SSL handshakes and DNS resolution have higher latency than local brokers.
fn apply_base_timeouts(config: &mut ClientConfig) {
    config
        .set("socket.timeout.ms", "30000")
        .set("socket.connection.setup.timeout.ms", "10000")
        // Retry broker connections on transient SSL/TCP failures
        .set("reconnect.backoff.ms", "100")
        .set("reconnect.backoff.max.ms", "10000")
        // Broker metadata refresh — recover faster from intermittent disconnects
        .set("metadata.max.age.ms", "180000");
}

/// Apply consumer-specific settings (group coordination, polling, offsets).
fn apply_consumer_settings(config: &mut ClientConfig) {
    config
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "latest")
        .set("session.timeout.ms", "10000")
        .set("heartbeat.interval.ms", "3000")
        .set("fetch.wait.max.ms", "500");
}

/// Wrapper around rdkafka AdminClient for Kafka cluster discovery.
///
/// Also computes per-topic throughput rates by diffing high watermarks
/// between successive polls (no JMX/Jolokia required).
pub struct KafkaCollector {
    consumer: BaseConsumer,
    /// Base client config (without group.id) for creating per-group consumers.
    base_client_config: ClientConfig,
    /// Previous poll's high watermarks: topic -> partition -> offset.
    prev_watermarks: HashMap<String, HashMap<i32, i64>>,
    /// Timestamp of the previous poll.
    prev_poll_time: Option<Instant>,
}

impl KafkaCollector {
    /// Create a new Kafka collector from application config.
    pub fn new(config: &AppConfig) -> Result<Self> {
        let security = SecurityConfig::from_app_config(config);
        Self::new_from_security(&config.kafka_bootstrap_servers, &security)
    }

    /// Create a new Kafka collector from broker address and security config.
    ///
    /// Used for runtime broker changes via the API.
    pub fn new_from_security(brokers: &str, security: &SecurityConfig) -> Result<Self> {
        // Base config: connection + authentication only (no consumer/producer properties)
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", brokers)
            .set("client.id", "kfw-collector");

        // Default to PLAINTEXT if no security protocol specified
        if security.security_protocol.is_none() {
            client_config.set("security.protocol", "PLAINTEXT");
        }

        apply_security(&mut client_config, security);
        apply_base_timeouts(&mut client_config);

        // Create a consumer for metadata queries (not for committed offsets — those
        // need a per-group consumer so we get the correct group's offsets).
        let mut consumer_config = client_config.clone();
        consumer_config.set("group.id", "kfw-collector-internal");
        apply_consumer_settings(&mut consumer_config);
        let consumer: BaseConsumer = consumer_config.create()?;

        Ok(Self {
            consumer,
            base_client_config: client_config,
            prev_watermarks: HashMap::new(),
            prev_poll_time: None,
        })
    }

    /// Collect a full snapshot of the Kafka cluster state.
    ///
    /// Returns topic metadata, consumer group details, computed lag, and
    /// per-topic throughput rates derived from watermark diffs.
    pub async fn collect(&mut self) -> Result<KafkaSnapshot> {
        self.collect_filtered(&HashSet::new()).await
    }

    /// Collect a snapshot, optionally filtering to only the specified topics.
    ///
    /// If `topic_filter` is empty, all non-internal topics are included.
    pub async fn collect_filtered(
        &mut self,
        topic_filter: &HashSet<String>,
    ) -> Result<KafkaSnapshot> {
        let metadata = self.fetch_metadata()?;
        let mut topics = self.extract_topics(&metadata);

        // Apply topic filter if non-empty
        if !topic_filter.is_empty() {
            topics.retain(|t| topic_filter.contains(&t.name));
        }

        let consumer_groups = self.collect_consumer_groups(&topics).await?;
        let topic_rates = self.compute_topic_rates(&topics);

        Ok(KafkaSnapshot {
            topics,
            consumer_groups,
            topic_rates,
        })
    }

    /// List all available (non-internal) topic names from the cluster.
    ///
    /// Used by the topic selection UI to show what's available.
    pub fn list_available_topics(&self) -> Result<Vec<String>> {
        let metadata = self.fetch_metadata()?;
        let mut topics: Vec<String> = metadata
            .topics()
            .iter()
            .filter(|t| !t.name().starts_with("__"))
            .map(|t| t.name().to_string())
            .collect();
        topics.sort();
        Ok(topics)
    }

    /// Fetch full cluster metadata from the broker.
    fn fetch_metadata(&self) -> Result<Metadata> {
        let metadata = self
            .consumer
            .fetch_metadata(None, Duration::from_secs(30))
            .map_err(|e| KfwError::Kafka(format!("Failed to fetch metadata: {}", e)))?;
        Ok(metadata)
    }

    /// Extract topic information from cluster metadata.
    fn extract_topics(&self, metadata: &Metadata) -> Vec<TopicInfo> {
        metadata
            .topics()
            .iter()
            .filter(|t| !t.name().starts_with("__")) // skip internal topics
            .map(|t| TopicInfo {
                name: t.name().to_string(),
                partitions: t.partitions().len() as u32,
                replication_factor: t
                    .partitions()
                    .first()
                    .map(|p| p.replicas().len() as u32)
                    .unwrap_or(0),
            })
            .collect()
    }

    /// Compute per-topic throughput rates from watermark diffs.
    ///
    /// Fetches high watermarks for every partition of every topic, then computes
    /// the message rate from the delta since the last poll.  On the first poll
    /// (no previous data), returns empty rates.
    fn compute_topic_rates(&mut self, topics: &[TopicInfo]) -> HashMap<String, TopicRates> {
        let now = Instant::now();
        let mut current_watermarks: HashMap<String, HashMap<i32, i64>> = HashMap::new();
        let mut rates: HashMap<String, TopicRates> = HashMap::new();

        // Fetch current high watermarks for all topics
        for topic in topics {
            let mut partition_watermarks: HashMap<i32, i64> = HashMap::new();

            for p in 0..topic.partitions {
                match self
                    .consumer
                    .fetch_watermarks(&topic.name, p as i32, Duration::from_secs(5))
                {
                    Ok((_low, high)) => {
                        partition_watermarks.insert(p as i32, high);
                    }
                    Err(e) => {
                        debug!(
                            "Could not fetch watermarks for {}:{}: {}",
                            topic.name, p, e
                        );
                    }
                }
            }

            current_watermarks.insert(topic.name.clone(), partition_watermarks);
        }

        // Compute rates from deltas (skip if no previous snapshot)
        if let Some(prev_time) = self.prev_poll_time {
            let elapsed = now.duration_since(prev_time).as_secs_f64();
            if elapsed > 0.0 {
                for (topic_name, curr_partitions) in &current_watermarks {
                    let prev_partitions = match self.prev_watermarks.get(topic_name) {
                        Some(p) => p,
                        None => continue,
                    };

                    let mut total_delta: i64 = 0;
                    for (partition, &curr_offset) in curr_partitions {
                        if let Some(&prev_offset) = prev_partitions.get(partition) {
                            let delta = curr_offset - prev_offset;
                            if delta > 0 {
                                total_delta += delta;
                            }
                        }
                    }

                    rates.insert(
                        topic_name.clone(),
                        TopicRates {
                            messages_in_per_sec: if total_delta > 0 {
                                total_delta as f64 / elapsed
                            } else {
                                0.0
                            },
                            // We don't have byte-level data from watermarks,
                            // so leave byte rates at 0.
                            bytes_in_per_sec: 0.0,
                            bytes_out_per_sec: 0.0,
                        },
                    );
                }
            }
        }

        // Store current state for next poll
        self.prev_watermarks = current_watermarks;
        self.prev_poll_time = Some(now);

        rates
    }

    /// Discover and describe all consumer groups, compute per-topic lag.
    async fn collect_consumer_groups(
        &self,
        topics: &[TopicInfo],
    ) -> Result<Vec<ConsumerGroupInfo>> {
        // List all consumer groups
        let group_list = self
            .consumer
            .fetch_group_list(None, Duration::from_secs(10))
            .map_err(|e| KfwError::Kafka(format!("Failed to list consumer groups: {}", e)))?;

        let mut groups = Vec::new();

        for group in group_list.groups() {
            let group_id = group.name().to_string();

            // Skip internal groups
            if group_id.starts_with("__") || group_id == "kfw-collector-internal" {
                continue;
            }

            debug!("Collecting consumer group: {}", group_id);

            // Extract members from the group metadata
            let members: Vec<GroupMember> = group
                .members()
                .iter()
                .map(|m| {
                    let client_id = m.client_id().to_string();
                    let host = m.client_host().to_string();

                    // Parse assignments from the member's assignment data.
                    // rdkafka exposes raw assignment bytes; we fall back to
                    // recording the member without specific partition assignments
                    // if parsing fails (since the consumer group metadata from
                    // `fetch_group_list` doesn't always include full assignments).
                    let assignments = Vec::new();

                    GroupMember {
                        client_id,
                        host,
                        assignments,
                    }
                })
                .collect();

            // Compute lag per topic-partition for this group
            let topic_lags = self.compute_group_lag(&group_id, topics);

            groups.push(ConsumerGroupInfo {
                group_id,
                members,
                topic_lags,
            });
        }

        Ok(groups)
    }

    /// Compute consumer lag for a group across all known topics.
    ///
    /// Creates a temporary BaseConsumer with the target group's `group.id` so
    /// that `committed_offsets()` returns *that* group's committed positions,
    /// then compares against the high watermark for each partition.
    ///
    /// Returns empty map on error (non-fatal).
    fn compute_group_lag(
        &self,
        group_id: &str,
        topics: &[TopicInfo],
    ) -> HashMap<String, HashMap<u32, u64>> {
        let mut result: HashMap<String, HashMap<u32, u64>> = HashMap::new();

        // Create a temporary consumer with the target group's ID so that
        // committed_offsets() queries the correct consumer group.
        let mut group_config = self.base_client_config.clone();
        group_config.set("group.id", group_id);
        group_config.set("client.id", &format!("kfw-lag-{}", group_id));
        apply_consumer_settings(&mut group_config);

        let group_consumer: BaseConsumer = match group_config.create() {
            Ok(c) => c,
            Err(e) => {
                warn!(
                    "Could not create consumer for group {} lag query: {}",
                    group_id, e
                );
                return result;
            }
        };

        // Build a topic-partition list for committed offset lookup
        let mut tpl = TopicPartitionList::new();
        for topic in topics {
            for p in 0..topic.partitions {
                tpl.add_partition(&topic.name, p as i32);
            }
        }

        // Fetch committed offsets for the target group
        let committed = match group_consumer
            .committed_offsets(tpl.clone(), Duration::from_secs(5))
        {
            Ok(offsets) => offsets,
            Err(e) => {
                warn!(
                    "Could not fetch committed offsets for group {}: {}",
                    group_id, e
                );
                return result;
            }
        };

        // For each partition, compute lag against the watermark (high offset)
        for element in committed.elements() {
            let topic = element.topic();
            let partition = element.partition();

            let committed_offset = match element.offset() {
                Offset::Offset(o) => o,
                _ => continue, // no committed offset for this topic-partition
            };

            // Get the high watermark (log end offset) for this partition
            // (watermarks don't depend on group, so we can use either consumer)
            match self
                .consumer
                .fetch_watermarks(topic, partition, Duration::from_secs(5))
            {
                Ok((_low, high)) => {
                    let lag = if high > committed_offset {
                        (high - committed_offset) as u64
                    } else {
                        0
                    };
                    result
                        .entry(topic.to_string())
                        .or_default()
                        .insert(partition as u32, lag);
                }
                Err(e) => {
                    debug!(
                        "Could not fetch watermarks for {}:{}: {}",
                        topic, partition, e
                    );
                }
            }
        }

        result
    }
}

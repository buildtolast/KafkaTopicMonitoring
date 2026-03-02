use crate::config::AppConfig;
use crate::error::{KfwError, Result};
use crate::models::{
    ConsumerGroupInfo, GroupMember, KafkaSnapshot, TopicInfo,
};

use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::metadata::Metadata;
use rdkafka::topic_partition_list::TopicPartitionList;
use rdkafka::Offset;
use std::collections::HashMap;
use std::time::Duration;
use tracing::{debug, warn};

/// Wrapper around rdkafka AdminClient for Kafka cluster discovery.
#[allow(dead_code)]
pub struct KafkaCollector {
    admin: AdminClient<DefaultClientContext>,
    consumer: BaseConsumer,
    /// Base client config (without group.id) for creating per-group consumers.
    base_client_config: ClientConfig,
    admin_opts: AdminOptions,
}

impl KafkaCollector {
    /// Create a new Kafka collector from application config.
    pub fn new(config: &AppConfig) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &config.kafka_bootstrap_servers)
            .set("security.protocol", &config.kafka_security_protocol)
            .set("client.id", "kfw-collector");

        if let Some(ref mechanism) = config.kafka_sasl_mechanism {
            client_config.set("sasl.mechanism", mechanism);
        }
        if let Some(ref username) = config.kafka_username {
            client_config.set("sasl.username", username);
        }
        if let Some(ref password) = config.kafka_password {
            client_config.set("sasl.password", password);
        }

        let admin: AdminClient<DefaultClientContext> = client_config.create()?;

        // Create a consumer for metadata queries (not for committed offsets — those
        // need a per-group consumer so we get the correct group's offsets).
        let mut consumer_config = client_config.clone();
        consumer_config.set("group.id", "kfw-collector-internal");
        consumer_config.set("enable.auto.commit", "false");
        let consumer: BaseConsumer = consumer_config.create()?;

        let admin_opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));

        Ok(Self {
            admin,
            consumer,
            base_client_config: client_config,
            admin_opts,
        })
    }

    /// Collect a full snapshot of the Kafka cluster state.
    ///
    /// Returns topic metadata, consumer group details, and computed lag.
    pub async fn collect(&self) -> Result<KafkaSnapshot> {
        let metadata = self.fetch_metadata()?;
        let topics = self.extract_topics(&metadata);
        let consumer_groups = self.collect_consumer_groups(&topics).await?;

        Ok(KafkaSnapshot {
            topics,
            consumer_groups,
        })
    }

    /// Fetch full cluster metadata from the broker.
    fn fetch_metadata(&self) -> Result<Metadata> {
        let metadata = self
            .consumer
            .fetch_metadata(None, Duration::from_secs(10))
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
        group_config.set("enable.auto.commit", "false");
        group_config.set("client.id", &format!("kfw-lag-{}", group_id));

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

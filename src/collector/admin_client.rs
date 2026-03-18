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
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// Check if an error message indicates an authorization/ACL failure.
fn is_auth_error(err: &str) -> bool {
    let lower = err.to_lowercase();
    lower.contains("authorization")
        || lower.contains("authenticated")
        || lower.contains("acl")
        || lower.contains("not authorized")
        || lower.contains("sasl authentication")
}

/// Timeout for individual watermark fetches (per-partition).
/// Kept short since once connected, broker responses are fast.
const WATERMARK_TIMEOUT: Duration = Duration::from_secs(2);

/// Timeout for committed offset queries (per-group, all partitions at once).
const COMMITTED_OFFSET_TIMEOUT: Duration = Duration::from_secs(5);

/// Timeout for metadata fetch (cluster-wide).
const METADATA_TIMEOUT: Duration = Duration::from_secs(15);

/// Timeout for group list fetch.
const GROUP_LIST_TIMEOUT: Duration = Duration::from_secs(10);

/// Cached high watermarks for all topic-partitions.
/// Fetched once per poll cycle and reused for both rate computation and lag queries.
type WatermarkCache = HashMap<String, HashMap<i32, i64>>;

/// Result from a single watermark-fetching shard.
struct ShardResult {
    watermarks: WatermarkCache,
    auth_failed_topics: HashSet<String>,
    fetched: u32,
    failed: u32,
}

/// Fetch watermarks for a subset of topics using a single consumer.
/// Runs on a blocking thread — one instance per shard.
/// Increments `completed_topics` after each topic for progress reporting.
fn fetch_watermarks_shard(
    consumer: &BaseConsumer,
    topics: &[TopicInfo],
    completed_topics: Arc<AtomicU32>,
) -> ShardResult {
    let mut watermarks: WatermarkCache = HashMap::new();
    let mut auth_failed_topics: HashSet<String> = HashSet::new();
    let mut fetched = 0u32;
    let mut failed = 0u32;

    for topic in topics {
        let mut partition_watermarks: HashMap<i32, i64> = HashMap::new();

        for p in 0..topic.partitions {
            match consumer.fetch_watermarks(&topic.name, p as i32, WATERMARK_TIMEOUT) {
                Ok((_low, high)) => {
                    partition_watermarks.insert(p as i32, high);
                    fetched += 1;
                }
                Err(e) => {
                    let err_str = e.to_string();
                    if is_auth_error(&err_str) {
                        auth_failed_topics.insert(topic.name.clone());
                    }
                    debug!(
                        "Could not fetch watermarks for {}:{}: {}",
                        topic.name, p, err_str
                    );
                    failed += 1;
                }
            }
        }

        watermarks.insert(topic.name.clone(), partition_watermarks);
        completed_topics.fetch_add(1, Ordering::Relaxed);
    }

    ShardResult {
        watermarks,
        auth_failed_topics,
        fetched,
        failed,
    }
}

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
///
/// ## Performance
///
/// Watermarks are fetched **once** per poll cycle into a shared cache and
/// reused for both rate computation and consumer-group lag queries.  This
/// eliminates the O(groups × partitions) redundant watermark fetches that
/// made cloud-hosted clusters (Confluent Cloud) painfully slow.
///
/// Per-group lag queries still need a temporary consumer with the target
/// group's `group.id` (to call `committed_offsets`), but each consumer is
/// cached and reused across polls to avoid repeated SSL handshakes.
pub struct KafkaCollector {
    consumer: BaseConsumer,
    /// Base client config (without group.id) for creating per-group consumers.
    base_client_config: ClientConfig,
    /// Previous poll's high watermarks: topic -> partition -> offset.
    prev_watermarks: HashMap<String, HashMap<i32, i64>>,
    /// Timestamp of the previous poll.
    prev_poll_time: Option<Instant>,
    /// Cached per-group consumers to avoid repeated SSL handshakes.
    /// Key: group_id, Value: BaseConsumer configured with that group.id.
    group_consumers: HashMap<String, BaseConsumer>,
    /// Pool of BaseConsumers for parallel watermark fetching.
    /// Each shard runs on its own blocking thread during watermark collection.
    /// Arc-wrapped so they can be moved into spawn_blocking tasks.
    watermark_shards: Vec<Arc<BaseConsumer>>,
}

impl KafkaCollector {
    /// Default number of parallel watermark fetch shards.
    const DEFAULT_PARALLELISM: usize = 8;

    /// Create a new Kafka collector from application config.
    pub fn new(config: &AppConfig) -> Result<Self> {
        let security = SecurityConfig::from_app_config(config);
        Self::new_from_security_with_parallelism(
            &config.kafka_bootstrap_servers,
            &security,
            config.watermark_parallelism,
        )
    }

    /// Create a new Kafka collector from broker address and security config.
    ///
    /// Used for runtime broker changes via the API.
    pub fn new_from_security(brokers: &str, security: &SecurityConfig) -> Result<Self> {
        Self::new_from_security_with_parallelism(brokers, security, Self::DEFAULT_PARALLELISM)
    }

    /// Create a new Kafka collector with explicit parallelism setting.
    fn new_from_security_with_parallelism(
        brokers: &str,
        security: &SecurityConfig,
        parallelism: usize,
    ) -> Result<Self> {
        let parallelism = parallelism.clamp(1, 64);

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

        // Create shard pool for parallel watermark fetching.
        // Each shard gets its own BaseConsumer (rdkafka consumers are !Send,
        // but Arc<BaseConsumer> is Send+Sync, allowing spawn_blocking usage).
        let mut watermark_shards = Vec::with_capacity(parallelism);
        for i in 0..parallelism {
            let mut shard_config = client_config.clone();
            shard_config
                .set("group.id", &format!("kfw-watermark-shard-{}", i))
                .set("client.id", &format!("kfw-wm-{}", i));
            apply_consumer_settings(&mut shard_config);
            let shard: BaseConsumer = shard_config.create()?;
            watermark_shards.push(Arc::new(shard));
        }
        info!(
            "Created {} parallel watermark fetch shards",
            watermark_shards.len()
        );

        Ok(Self {
            consumer,
            base_client_config: client_config,
            prev_watermarks: HashMap::new(),
            prev_poll_time: None,
            group_consumers: HashMap::new(),
            watermark_shards,
        })
    }

    /// Collect a full snapshot of the Kafka cluster state.
    ///
    /// Returns topic metadata, consumer group details, computed lag, and
    /// per-topic throughput rates derived from watermark diffs.
    pub async fn collect(&mut self) -> Result<KafkaSnapshot> {
        self.collect_filtered(
            &HashSet::new(),
            None::<fn(&str, u32, u32, Option<&str>)>,
            None::<fn(&[TopicInfo])>,
        ).await
    }

    /// Collect a snapshot, optionally filtering to only the specified topics.
    ///
    /// If `topic_filter` is empty, all non-internal topics are included.
    ///
    /// ## Performance
    ///
    /// Watermarks are fetched once upfront and shared between rate computation
    /// and all consumer-group lag queries.  Per-group consumers are cached
    /// across polls to avoid repeated SSL handshakes.
    ///
    /// ## Progress callback
    ///
    /// If provided, `on_status` is called at each major phase so the caller
    /// can relay progress to the UI (e.g. via WebSocket).  Signature:
    /// `(message, step, total_steps, detail)`.
    ///
    /// ## Topic preview callback
    ///
    /// If provided, `on_topics_discovered` is called immediately after metadata
    /// fetch + filtering with the list of discovered topics, enabling the UI
    /// to render topic nodes before watermarks/groups are fetched.
    pub async fn collect_filtered<F, G>(
        &mut self,
        topic_filter: &HashSet<String>,
        mut on_status: Option<F>,
        mut on_topics_discovered: Option<G>,
    ) -> Result<KafkaSnapshot>
    where
        F: FnMut(&str, u32, u32, Option<&str>),
        G: FnMut(&[TopicInfo]),
    {
        let poll_start = Instant::now();
        let total = 4u32; // metadata, watermarks, rates, consumer groups

        // Step 1: Fetch cluster metadata
        if let Some(ref mut cb) = on_status {
            cb("Connecting to cluster\u{2026}", 1, total, None);
        }
        let metadata = self.fetch_metadata()?;
        let mut topics = self.extract_topics(&metadata);

        // Apply topic filter if non-empty
        if !topic_filter.is_empty() {
            topics.retain(|t| topic_filter.contains(&t.name));
        }

        // Notify caller of discovered topics (for early UI rendering)
        if let Some(ref mut cb) = on_topics_discovered {
            cb(&topics);
        }

        let total_partitions: u32 = topics.iter().map(|t| t.partitions).sum();

        let mut all_warnings: Vec<String> = Vec::new();

        // Step 2: Fetch watermarks for all partitions (with sub-step progress)
        let step2_msg = format!(
            "Reading {} topics ({} partitions, {} shards)\u{2026}",
            topics.len(),
            total_partitions,
            self.watermark_shards.len()
        );
        if let Some(ref mut cb) = on_status {
            cb(&step2_msg, 2, total, None);
        }
        let (watermarks, wm_warnings) = if on_status.is_some() {
            // Spawn shards and poll progress every 500ms while awaiting
            let total_topics = topics.len() as u32;
            let (handles, completed_counter) = self.spawn_watermark_shards(&topics);

            if handles.is_empty() {
                self.merge_watermark_results(Vec::new())
            } else {
                let mut join_set = tokio::task::JoinSet::new();
                for handle in handles {
                    join_set.spawn(async { handle.await });
                }
                let mut shard_results = Vec::new();
                let mut progress_tick = tokio::time::interval(Duration::from_millis(500));
                progress_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                progress_tick.tick().await; // consume first immediate tick
                loop {
                    tokio::select! {
                        result = join_set.join_next() => {
                            match result {
                                Some(Ok(inner)) => shard_results.push(inner),
                                Some(Err(e)) => warn!("Watermark shard join error: {}", e),
                                None => break,
                            }
                        }
                        _ = progress_tick.tick() => {
                            if let Some(ref mut cb) = on_status {
                                let done = completed_counter.load(Ordering::Relaxed);
                                let detail = format!("{}/{} topics", done, total_topics);
                                cb(&step2_msg, 2, total, Some(&detail));
                            }
                        }
                    }
                }
                // Final progress
                if let Some(ref mut cb) = on_status {
                    let detail = format!("{}/{} topics", total_topics, total_topics);
                    cb(&step2_msg, 2, total, Some(&detail));
                }
                self.merge_watermark_results(shard_results)
            }
        } else {
            self.fetch_all_watermarks(&topics).await
        };
        all_warnings.extend(wm_warnings);
        let watermark_duration = poll_start.elapsed();

        // Step 3: Compute rates
        if let Some(ref mut cb) = on_status {
            cb("Computing throughput rates\u{2026}", 3, total, None);
        }
        let topic_rates = self.compute_topic_rates_from_cache(&watermarks);

        // Step 4: Discover consumer groups + lag
        if let Some(ref mut cb) = on_status {
            cb("Discovering consumer groups\u{2026}", 4, total, None);
        }
        let (consumer_groups, group_warnings) = self.collect_consumer_groups(&topics, &watermarks).await?;
        all_warnings.extend(group_warnings);

        debug!(
            "Poll complete: {} topics, {} partitions, watermarks in {:.1}s, total {:.1}s",
            topics.len(),
            total_partitions,
            watermark_duration.as_secs_f64(),
            poll_start.elapsed().as_secs_f64(),
        );

        Ok(KafkaSnapshot {
            topics,
            consumer_groups,
            topic_rates,
            warnings: all_warnings,
        })
    }

    /// Verify broker connectivity and credentials by attempting a metadata fetch.
    ///
    /// Returns the number of brokers and topics discovered on success.
    /// On failure (bad credentials, unreachable broker), returns the error.
    pub fn verify_connection(&self) -> Result<(usize, usize)> {
        let metadata = self.fetch_metadata()?;
        let broker_count = metadata.brokers().len();
        let topic_count = metadata
            .topics()
            .iter()
            .filter(|t| !t.name().starts_with("__"))
            .count();
        Ok((broker_count, topic_count))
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
            .fetch_metadata(None, METADATA_TIMEOUT)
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

    /// Spawn parallel watermark fetch shards and return the join handles
    /// plus a shared counter for progress tracking.
    ///
    /// The caller is responsible for awaiting the handles and merging results.
    /// The `completed_topics` counter is incremented by each shard as it
    /// finishes fetching a topic, enabling live progress reporting.
    fn spawn_watermark_shards(
        &self,
        topics: &[TopicInfo],
    ) -> (
        Vec<tokio::task::JoinHandle<ShardResult>>,
        Arc<AtomicU32>,
    ) {
        let num_shards = self.watermark_shards.len();
        let completed_topics = Arc::new(AtomicU32::new(0));

        // Distribute topics round-robin across shards
        let mut shard_topics: Vec<Vec<TopicInfo>> = (0..num_shards).map(|_| Vec::new()).collect();
        for (i, topic) in topics.iter().enumerate() {
            shard_topics[i % num_shards].push(topic.clone());
        }

        // Spawn each shard on a blocking thread
        let mut handles = Vec::with_capacity(num_shards);
        for (shard_idx, topics_chunk) in shard_topics.into_iter().enumerate() {
            if topics_chunk.is_empty() {
                continue;
            }
            let consumer = Arc::clone(&self.watermark_shards[shard_idx]);
            let counter = Arc::clone(&completed_topics);
            handles.push(tokio::task::spawn_blocking(move || {
                fetch_watermarks_shard(&consumer, &topics_chunk, counter)
            }));
        }

        (handles, completed_topics)
    }

    /// Fetch high watermarks for every partition of every topic using parallel shards.
    ///
    /// Topics are distributed round-robin across the shard pool. Each shard runs
    /// on a blocking thread (`spawn_blocking`) so all shards fetch concurrently.
    ///
    /// Returns `(watermark_cache, warnings)`.
    /// Individual partition failures are logged and skipped (non-fatal).
    /// Authorization failures are collected as warnings for the UI.
    async fn fetch_all_watermarks(&self, topics: &[TopicInfo]) -> (WatermarkCache, Vec<String>) {
        let (handles, _counter) = self.spawn_watermark_shards(topics);

        let mut results: Vec<std::result::Result<ShardResult, tokio::task::JoinError>> = Vec::new();
        for handle in handles {
            results.push(handle.await);
        }

        self.merge_watermark_results(results)
    }

    /// Merge results from parallel watermark shard tasks into a single cache.
    fn merge_watermark_results(
        &self,
        results: Vec<std::result::Result<ShardResult, tokio::task::JoinError>>,
    ) -> (WatermarkCache, Vec<String>) {
        let num_shards = self.watermark_shards.len();

        // Merge results from all shards
        let mut watermarks: WatermarkCache = HashMap::new();
        let mut auth_failed_topics: HashSet<String> = HashSet::new();
        let mut total_fetched = 0u32;
        let mut total_failed = 0u32;

        for result in results {
            match result {
                Ok(shard_result) => {
                    watermarks.extend(shard_result.watermarks);
                    auth_failed_topics.extend(shard_result.auth_failed_topics);
                    total_fetched += shard_result.fetched;
                    total_failed += shard_result.failed;
                }
                Err(e) => {
                    warn!("Watermark shard task panicked: {}", e);
                }
            }
        }

        if total_failed > 0 {
            warn!(
                "Watermark fetch: {}/{} partitions succeeded ({} failed, {} shards)",
                total_fetched,
                total_fetched + total_failed,
                total_failed,
                num_shards
            );
        }

        let mut warnings: Vec<String> = Vec::new();
        if !auth_failed_topics.is_empty() {
            let count = auth_failed_topics.len();
            if count <= 3 {
                let mut names: Vec<_> = auth_failed_topics.into_iter().collect();
                names.sort();
                warnings.push(format!(
                    "Topic authorization failed for: {}. Grant Describe ACL on these topics.",
                    names.join(", ")
                ));
            } else {
                warnings.push(format!(
                    "Topic authorization failed for {} topics. Grant Describe ACL on Topic * (prefixed).",
                    count
                ));
            }
        }

        (watermarks, warnings)
    }

    /// Compute per-topic throughput rates from a pre-fetched watermark cache.
    ///
    /// Compares current watermarks against the previous poll's snapshot to
    /// derive message rates.  On the first poll (no previous data), returns
    /// empty rates and stores the baseline.
    fn compute_topic_rates_from_cache(
        &mut self,
        current_watermarks: &WatermarkCache,
    ) -> HashMap<String, TopicRates> {
        let now = Instant::now();
        let mut rates: HashMap<String, TopicRates> = HashMap::new();

        // Compute rates from deltas (skip if no previous snapshot)
        if let Some(prev_time) = self.prev_poll_time {
            let elapsed = now.duration_since(prev_time).as_secs_f64();
            if elapsed > 0.0 {
                for (topic_name, curr_partitions) in current_watermarks {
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
        self.prev_watermarks = current_watermarks.clone();
        self.prev_poll_time = Some(now);

        rates
    }

    /// Discover and describe all consumer groups, compute per-topic lag.
    ///
    /// Uses the shared watermark cache for lag computation instead of
    /// re-fetching watermarks per group.
    /// Returns `(groups, warnings)`.
    async fn collect_consumer_groups(
        &mut self,
        topics: &[TopicInfo],
        watermarks: &WatermarkCache,
    ) -> Result<(Vec<ConsumerGroupInfo>, Vec<String>)> {
        let mut warnings: Vec<String> = Vec::new();

        // List all consumer groups
        let group_list = match self
            .consumer
            .fetch_group_list(None, GROUP_LIST_TIMEOUT)
        {
            Ok(list) => list,
            Err(e) => {
                let err_str = e.to_string();
                if is_auth_error(&err_str) {
                    warnings.push(
                        "Consumer group authorization failed. Grant Describe + Read ACL on Group * (prefixed).".to_string()
                    );
                    warn!("Group list authorization failed: {}", err_str);
                    return Ok((Vec::new(), warnings));
                }
                return Err(KfwError::Kafka(format!("Failed to list consumer groups: {}", err_str)));
            }
        };

        let mut groups = Vec::new();
        let mut active_group_ids: HashSet<String> = HashSet::new();
        let mut lag_auth_failures = 0u32;

        for group in group_list.groups() {
            let group_id = group.name().to_string();

            // Skip internal groups
            if group_id.starts_with("__") || group_id == "kfw-collector-internal" {
                continue;
            }

            active_group_ids.insert(group_id.clone());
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

            // Compute lag using cached watermarks (no extra broker calls)
            let (topic_lags, auth_failed) = self.compute_group_lag_cached(&group_id, topics, watermarks);
            if auth_failed {
                lag_auth_failures += 1;
            }

            groups.push(ConsumerGroupInfo {
                group_id,
                members,
                topic_lags,
            });
        }

        if lag_auth_failures > 0 {
            warnings.push(format!(
                "Committed offset fetch failed for {} group(s). Grant Read ACL on Group * (prefixed) to see lag data.",
                lag_auth_failures
            ));
        }

        // Evict cached consumers for groups that no longer exist
        let stale: Vec<String> = self
            .group_consumers
            .keys()
            .filter(|id| !active_group_ids.contains(*id))
            .cloned()
            .collect();
        for id in &stale {
            debug!("Evicting cached consumer for departed group: {}", id);
            self.group_consumers.remove(id);
        }
        if !stale.is_empty() {
            info!("Evicted {} stale group consumer(s)", stale.len());
        }

        Ok((groups, warnings))
    }

    /// Get or create a cached consumer for a specific consumer group.
    ///
    /// Consumers are cached to avoid the SSL handshake cost on every poll
    /// (significant for cloud-hosted Kafka like Confluent Cloud).
    fn get_or_create_group_consumer(&mut self, group_id: &str) -> Option<&BaseConsumer> {
        if !self.group_consumers.contains_key(group_id) {
            let mut group_config = self.base_client_config.clone();
            group_config.set("group.id", group_id);
            group_config.set("client.id", &format!("kfw-lag-{}", group_id));
            apply_consumer_settings(&mut group_config);

            match group_config.create::<BaseConsumer>() {
                Ok(c) => {
                    debug!("Created and cached consumer for group: {}", group_id);
                    self.group_consumers.insert(group_id.to_string(), c);
                }
                Err(e) => {
                    warn!(
                        "Could not create consumer for group {} lag query: {}",
                        group_id, e
                    );
                    return None;
                }
            }
        }
        self.group_consumers.get(group_id)
    }

    /// Compute consumer lag for a group using the shared watermark cache.
    ///
    /// Only fetches **committed offsets** from the broker (one call per group).
    /// Watermarks come from the pre-fetched cache — no extra broker round-trips.
    ///
    /// Returns `(lag_map, auth_failed)`. Empty map on error (non-fatal).
    fn compute_group_lag_cached(
        &mut self,
        group_id: &str,
        topics: &[TopicInfo],
        watermarks: &WatermarkCache,
    ) -> (HashMap<String, HashMap<u32, u64>>, bool) {
        let mut result: HashMap<String, HashMap<u32, u64>> = HashMap::new();

        let group_consumer = match self.get_or_create_group_consumer(group_id) {
            Some(c) => c,
            None => return (result, false),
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
            .committed_offsets(tpl.clone(), COMMITTED_OFFSET_TIMEOUT)
        {
            Ok(offsets) => offsets,
            Err(e) => {
                let err_str = e.to_string();
                let auth_failed = is_auth_error(&err_str);
                if auth_failed {
                    warn!(
                        "Authorization failed fetching committed offsets for group {}: {}",
                        group_id, err_str
                    );
                } else {
                    warn!(
                        "Could not fetch committed offsets for group {}: {}",
                        group_id, err_str
                    );
                }
                // If the cached consumer is broken, evict it so it's recreated next poll
                self.group_consumers.remove(group_id);
                return (result, auth_failed);
            }
        };

        // For each partition, compute lag against the cached watermark
        for element in committed.elements() {
            let topic = element.topic();
            let partition = element.partition();

            let committed_offset = match element.offset() {
                Offset::Offset(o) => o,
                _ => continue, // no committed offset for this topic-partition
            };

            // Look up the high watermark from the cache (no broker call)
            if let Some(partition_watermarks) = watermarks.get(topic) {
                if let Some(&high) = partition_watermarks.get(&partition) {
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
            }
        }

        (result, false)
    }
}

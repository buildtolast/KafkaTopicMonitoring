use crate::error::Result;
use crate::models::{ClientRate, JmxMetrics, TopicRates};

use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
use std::time::Duration;
use tracing::{debug, warn};

/// Default Jolokia port.
const DEFAULT_JOLOKIA_PORT: u16 = 8778;

/// HTTP-based JMX metric scraper using the Jolokia REST API.
///
/// Queries broker-side MBeans for per-topic and per-client throughput metrics.
/// Each broker in the cluster should have Jolokia enabled as a JVM agent.
pub struct JolokiaScraper {
    endpoints: Vec<String>,
    client: Client,
}

/// Jolokia response envelope.
#[derive(Debug, Deserialize)]
struct JolokiaResponse {
    #[serde(default)]
    value: Option<serde_json::Value>,
    status: u32,
}

impl JolokiaScraper {
    /// Create a new scraper from a comma-separated list of host:port endpoints.
    ///
    /// If a host doesn't include a port, the default Jolokia port (8778) is used.
    pub fn new(endpoints: &str) -> Self {
        let parsed: Vec<String> = endpoints
            .split(',')
            .map(|e| {
                let trimmed = e.trim();
                if trimmed.contains(':') {
                    format!("http://{}", trimmed)
                } else {
                    format!("http://{}:{}", trimmed, DEFAULT_JOLOKIA_PORT)
                }
            })
            .collect();

        let client = Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_default();

        Self {
            endpoints: parsed,
            client,
        }
    }

    /// Scrape JMX metrics from all configured Jolokia endpoints.
    ///
    /// Queries three MBean types:
    ///   - `BrokerTopicMetrics/MessagesInPerSec` per topic
    ///   - `BrokerTopicMetrics/BytesInPerSec` per topic
    ///   - `BrokerTopicMetrics/BytesOutPerSec` per topic
    ///
    /// Aggregates rates across all brokers. On connection failure for any single
    /// endpoint, logs a warning and continues with the remaining brokers.
    pub async fn scrape(&self) -> Result<JmxMetrics> {
        let mut metrics = JmxMetrics::default();

        for endpoint in &self.endpoints {
            match self.scrape_endpoint(endpoint).await {
                Ok((topic_rates, producer_rates, consumer_rates)) => {
                    // Merge topic rates (sum across brokers)
                    for (topic, rates) in topic_rates {
                        let entry = metrics.topic_rates.entry(topic).or_default();
                        entry.messages_in_per_sec += rates.messages_in_per_sec;
                        entry.bytes_in_per_sec += rates.bytes_in_per_sec;
                        entry.bytes_out_per_sec += rates.bytes_out_per_sec;
                    }
                    // Merge producer rates
                    for (client_id, rate) in producer_rates {
                        let entry = metrics.producer_rates.entry(client_id).or_default();
                        entry.messages_per_sec += rate.messages_per_sec;
                        entry.bytes_per_sec += rate.bytes_per_sec;
                    }
                    // Merge consumer rates
                    for (client_id, rate) in consumer_rates {
                        let entry = metrics.consumer_rates.entry(client_id).or_default();
                        entry.messages_per_sec += rate.messages_per_sec;
                        entry.bytes_per_sec += rate.bytes_per_sec;
                    }
                }
                Err(e) => {
                    warn!("JMX scrape failed for {}: {} (skipping)", endpoint, e);
                }
            }
        }

        Ok(metrics)
    }

    /// Scrape a single Jolokia endpoint for topic and client metrics.
    async fn scrape_endpoint(
        &self,
        endpoint: &str,
    ) -> Result<(
        HashMap<String, TopicRates>,
        HashMap<String, ClientRate>,
        HashMap<String, ClientRate>,
    )> {
        let topic_rates = self.scrape_topic_metrics(endpoint).await?;
        let producer_rates = self.scrape_client_produce_rates(endpoint).await?;
        let consumer_rates = self.scrape_client_fetch_rates(endpoint).await?;
        Ok((topic_rates, producer_rates, consumer_rates))
    }

    /// Query per-topic BrokerTopicMetrics (MessagesInPerSec, BytesInPerSec, BytesOutPerSec).
    async fn scrape_topic_metrics(
        &self,
        endpoint: &str,
    ) -> Result<HashMap<String, TopicRates>> {
        let mut rates: HashMap<String, TopicRates> = HashMap::new();

        // MessagesInPerSec per topic
        let messages_in = self
            .query_jolokia(
                endpoint,
                "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=*",
            )
            .await;

        if let Some(values) = messages_in {
            Self::parse_topic_metric(&values, &mut rates, |entry, rate| {
                entry.messages_in_per_sec = rate;
            });
        }

        // BytesInPerSec per topic
        let bytes_in = self
            .query_jolokia(
                endpoint,
                "kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec,topic=*",
            )
            .await;

        if let Some(values) = bytes_in {
            Self::parse_topic_metric(&values, &mut rates, |entry, rate| {
                entry.bytes_in_per_sec = rate;
            });
        }

        // BytesOutPerSec per topic
        let bytes_out = self
            .query_jolokia(
                endpoint,
                "kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec,topic=*",
            )
            .await;

        if let Some(values) = bytes_out {
            Self::parse_topic_metric(&values, &mut rates, |entry, rate| {
                entry.bytes_out_per_sec = rate;
            });
        }

        Ok(rates)
    }

    /// Query per-client-id produce rates.
    async fn scrape_client_produce_rates(
        &self,
        endpoint: &str,
    ) -> Result<HashMap<String, ClientRate>> {
        let mut rates: HashMap<String, ClientRate> = HashMap::new();

        let produce_data = self
            .query_jolokia(
                endpoint,
                "kafka.server:type=Produce,client-id=*",
            )
            .await;

        if let Some(values) = produce_data {
            if let Some(obj) = values.as_object() {
                for (mbean_name, mbean_value) in obj {
                    if let Some(client_id) = Self::extract_client_id(mbean_name) {
                        let messages = Self::extract_one_minute_rate(mbean_value);
                        let entry = rates.entry(client_id).or_default();
                        entry.messages_per_sec = messages;
                    }
                }
            }
        }

        Ok(rates)
    }

    /// Query per-client-id fetch (consume) rates.
    async fn scrape_client_fetch_rates(
        &self,
        endpoint: &str,
    ) -> Result<HashMap<String, ClientRate>> {
        let mut rates: HashMap<String, ClientRate> = HashMap::new();

        let fetch_data = self
            .query_jolokia(
                endpoint,
                "kafka.server:type=Fetch,client-id=*",
            )
            .await;

        if let Some(values) = fetch_data {
            if let Some(obj) = values.as_object() {
                for (mbean_name, mbean_value) in obj {
                    if let Some(client_id) = Self::extract_client_id(mbean_name) {
                        let messages = Self::extract_one_minute_rate(mbean_value);
                        let entry = rates.entry(client_id).or_default();
                        entry.messages_per_sec = messages;
                    }
                }
            }
        }

        Ok(rates)
    }

    /// Send a Jolokia read request and return the response value.
    async fn query_jolokia(
        &self,
        endpoint: &str,
        mbean: &str,
    ) -> Option<serde_json::Value> {
        let url = format!("{}/jolokia/read/{}", endpoint, mbean);
        debug!("Querying Jolokia: {}", url);

        match self.client.get(&url).send().await {
            Ok(response) => match response.json::<JolokiaResponse>().await {
                Ok(jr) => {
                    if jr.status == 200 {
                        jr.value
                    } else {
                        debug!("Jolokia returned status {} for {}", jr.status, mbean);
                        None
                    }
                }
                Err(e) => {
                    debug!("Failed to parse Jolokia response for {}: {}", mbean, e);
                    None
                }
            },
            Err(e) => {
                debug!("Jolokia request failed for {}: {}", url, e);
                None
            }
        }
    }

    /// Parse a topic-level metric from the Jolokia response value.
    ///
    /// The response is a map of MBean names to metric values. Each MBean name
    /// contains `topic=<name>` which we extract.
    fn parse_topic_metric(
        values: &serde_json::Value,
        rates: &mut HashMap<String, TopicRates>,
        setter: impl Fn(&mut TopicRates, f64),
    ) {
        if let Some(obj) = values.as_object() {
            for (mbean_name, mbean_value) in obj {
                if let Some(topic) = Self::extract_topic_name(mbean_name) {
                    let rate = Self::extract_one_minute_rate(mbean_value);
                    let entry = rates.entry(topic).or_default();
                    setter(entry, rate);
                }
            }
        }
    }

    /// Extract the `topic=<name>` value from an MBean name string.
    fn extract_topic_name(mbean: &str) -> Option<String> {
        mbean
            .split(',')
            .find(|part| part.starts_with("topic="))
            .map(|part| part.trim_start_matches("topic=").to_string())
    }

    /// Extract the `client-id=<name>` value from an MBean name string.
    fn extract_client_id(mbean: &str) -> Option<String> {
        mbean
            .split(',')
            .find(|part| part.starts_with("client-id="))
            .map(|part| part.trim_start_matches("client-id=").to_string())
    }

    /// Extract the OneMinuteRate from a Jolokia metric value object.
    fn extract_one_minute_rate(value: &serde_json::Value) -> f64 {
        value
            .get("OneMinuteRate")
            .or_else(|| value.get("oneMinuteRate"))
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_topic_name() {
        let mbean = "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=orders";
        assert_eq!(
            JolokiaScraper::extract_topic_name(mbean),
            Some("orders".to_string())
        );
    }

    #[test]
    fn test_extract_topic_name_missing() {
        let mbean = "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec";
        assert_eq!(JolokiaScraper::extract_topic_name(mbean), None);
    }

    #[test]
    fn test_extract_client_id() {
        let mbean = "kafka.server:type=Produce,client-id=order-svc-001";
        assert_eq!(
            JolokiaScraper::extract_client_id(mbean),
            Some("order-svc-001".to_string())
        );
    }

    #[test]
    fn test_extract_one_minute_rate() {
        let value = serde_json::json!({
            "OneMinuteRate": 42.5,
            "FiveMinuteRate": 40.0,
        });
        assert!((JolokiaScraper::extract_one_minute_rate(&value) - 42.5).abs() < f64::EPSILON);
    }

    #[test]
    fn test_extract_one_minute_rate_missing() {
        let value = serde_json::json!({ "Count": 100 });
        assert!((JolokiaScraper::extract_one_minute_rate(&value)).abs() < f64::EPSILON);
    }

    #[test]
    fn test_endpoint_parsing() {
        let scraper = JolokiaScraper::new("broker1:8778,broker2,broker3:9999");
        assert_eq!(scraper.endpoints.len(), 3);
        assert_eq!(scraper.endpoints[0], "http://broker1:8778");
        assert_eq!(scraper.endpoints[1], "http://broker2:8778");
        assert_eq!(scraper.endpoints[2], "http://broker3:9999");
    }
}

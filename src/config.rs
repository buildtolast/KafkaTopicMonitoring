use clap::Parser;
use serde::{Deserialize, Serialize};

/// KafkaWorkflow — Real-time Kafka topology & throughput visualization dashboard.
#[derive(Parser, Clone)]
#[command(name = "kfw", version, about)]
pub struct AppConfig {
    /// Comma-separated Kafka bootstrap servers.
    #[arg(long, env = "KAFKA_BOOTSTRAP_SERVERS", default_value = "localhost:9092")]
    pub kafka_bootstrap_servers: String,

    /// Kafka security protocol: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL.
    #[arg(long, env = "KAFKA_SECURITY_PROTOCOL", default_value = "PLAINTEXT")]
    pub kafka_security_protocol: String,

    /// SASL mechanism: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512. Optional.
    #[arg(long, env = "KAFKA_SASL_MECHANISM")]
    pub kafka_sasl_mechanism: Option<String>,

    /// SASL username. Optional.
    #[arg(long, env = "KAFKA_USERNAME")]
    pub kafka_username: Option<String>,

    /// SASL password. Optional.
    #[arg(long, env = "KAFKA_PASSWORD")]
    pub kafka_password: Option<String>,

    /// Path to application identity mapping YAML file (global fallback).
    #[arg(long, env = "APP_MAPPING_FILE", default_value = "config/app-mappings.yaml")]
    pub app_mapping_file: String,

    /// Directory for per-cluster configuration.
    /// Each cluster gets `<dir>/<cluster-name>/app-mappings.yaml`.
    #[arg(long, env = "APP_MAPPING_DIR", default_value = "config/clusters")]
    pub app_mapping_dir: String,

    /// Metric collection interval in seconds.
    #[arg(long, env = "POLL_INTERVAL_SECS", default_value_t = 5)]
    pub poll_interval_secs: u64,

    /// Rolling window for metric history (minutes).
    #[arg(long, env = "ROLLING_WINDOW_MINUTES", default_value_t = 30)]
    pub rolling_window_minutes: u64,

    /// HTTP server bind address.
    #[arg(long, env = "SERVER_HOST", default_value = "0.0.0.0")]
    pub server_host: String,

    /// HTTP server port.
    #[arg(long, env = "SERVER_PORT", default_value_t = 8080)]
    pub server_port: u16,

    /// Number of parallel watermark fetch threads (1-64).
    /// Higher values reduce poll time for clusters with many topics/partitions.
    #[arg(long, env = "WATERMARK_PARALLELISM", default_value_t = 8)]
    pub watermark_parallelism: usize,

    /// Default layout view: "sankey" or "dashboard".
    #[arg(long, env = "DEFAULT_LAYOUT", default_value = "sankey")]
    pub default_layout: String,

    /// Log level filter (e.g. "info", "debug", "warn").
    #[arg(long, env = "RUST_LOG", default_value = "info")]
    pub log_level: String,
}

impl AppConfig {
    /// Parse configuration from CLI arguments and environment variables.
    pub fn from_args_and_env() -> Self {
        let config = AppConfig::parse();
        config.validate();
        config
    }

    /// Validate configuration values.
    fn validate(&self) {
        let valid_protocols = ["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"];
        assert!(
            valid_protocols.contains(&self.kafka_security_protocol.as_str()),
            "Invalid KAFKA_SECURITY_PROTOCOL: '{}'. Must be one of: {:?}",
            self.kafka_security_protocol,
            valid_protocols,
        );

        let valid_layouts = ["sankey", "dashboard"];
        assert!(
            valid_layouts.contains(&self.default_layout.as_str()),
            "Invalid DEFAULT_LAYOUT: '{}'. Must be one of: {:?}",
            self.default_layout,
            valid_layouts,
        );

        if self.kafka_security_protocol.starts_with("SASL") {
            assert!(
                self.kafka_sasl_mechanism.is_some(),
                "KAFKA_SASL_MECHANISM is required when security protocol is {}",
                self.kafka_security_protocol,
            );
        }

        assert!(
            self.poll_interval_secs >= 1,
            "POLL_INTERVAL_SECS must be at least 1, got {}",
            self.poll_interval_secs,
        );

        assert!(
            self.watermark_parallelism >= 1 && self.watermark_parallelism <= 64,
            "WATERMARK_PARALLELISM must be 1-64, got {}",
            self.watermark_parallelism,
        );
    }

    /// Return a safe subset of config (no secrets) for the /api/config endpoint.
    pub fn safe_subset(&self) -> serde_json::Value {
        serde_json::json!({
            "kafka_bootstrap_servers": self.kafka_bootstrap_servers,
            "kafka_security_protocol": self.kafka_security_protocol,
            "app_mapping_file": self.app_mapping_file,
            "app_mapping_dir": self.app_mapping_dir,
            "poll_interval_secs": self.poll_interval_secs,
            "rolling_window_minutes": self.rolling_window_minutes,
            "server_host": self.server_host,
            "server_port": self.server_port,
            "watermark_parallelism": self.watermark_parallelism,
            "default_layout": self.default_layout,
            "log_level": self.log_level,
        })
    }
}

// ---------------------------------------------------------------------------
// Security configuration (extractable for runtime broker changes)
// ---------------------------------------------------------------------------

/// SASL/SSL security configuration for Kafka connections.
///
/// Can be derived from `AppConfig` at startup or set at runtime via the
/// broker configuration API.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SecurityConfig {
    pub security_protocol: Option<String>,
    pub sasl_mechanism: Option<String>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
}

/// Type alias for shared mutable security config.
pub type SharedSecurityConfig = std::sync::Arc<tokio::sync::RwLock<SecurityConfig>>;

impl SecurityConfig {
    /// Returns true if any security field is set.
    pub fn is_configured(&self) -> bool {
        self.security_protocol.is_some()
            || self.sasl_mechanism.is_some()
            || self.sasl_username.is_some()
            || self.sasl_password.is_some()
    }

    /// Create a SecurityConfig from the startup AppConfig.
    pub fn from_app_config(config: &AppConfig) -> Self {
        let protocol = if config.kafka_security_protocol == "PLAINTEXT" {
            None
        } else {
            Some(config.kafka_security_protocol.clone())
        };
        Self {
            security_protocol: protocol,
            sasl_mechanism: config.kafka_sasl_mechanism.clone(),
            sasl_username: config.kafka_username.clone(),
            sasl_password: config.kafka_password.clone(),
        }
    }
}

/// Validate a broker address string (comma-separated host:port pairs).
pub fn validate_brokers(brokers: &str) -> Result<(), String> {
    let trimmed = brokers.trim();
    if trimmed.is_empty() {
        return Err("Broker address must not be empty".to_string());
    }
    for part in trimmed.split(',') {
        let part = part.trim();
        if part.is_empty() {
            return Err("Empty broker entry in comma-separated list".to_string());
        }
        // Must contain a colon for host:port
        if !part.contains(':') {
            return Err(format!("Broker '{}' missing port (expected host:port)", part));
        }
    }
    Ok(())
}

impl std::fmt::Debug for AppConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppConfig")
            .field("kafka_bootstrap_servers", &self.kafka_bootstrap_servers)
            .field("kafka_security_protocol", &self.kafka_security_protocol)
            .field("kafka_sasl_mechanism", &self.kafka_sasl_mechanism)
            .field("kafka_username", &self.kafka_username.as_ref().map(|_| "***"))
            .field("kafka_password", &self.kafka_password.as_ref().map(|_| "***"))
            .field("app_mapping_file", &self.app_mapping_file)
            .field("app_mapping_dir", &self.app_mapping_dir)
            .field("poll_interval_secs", &self.poll_interval_secs)
            .field("rolling_window_minutes", &self.rolling_window_minutes)
            .field("server_host", &self.server_host)
            .field("server_port", &self.server_port)
            .field("default_layout", &self.default_layout)
            .field("log_level", &self.log_level)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> AppConfig {
        AppConfig {
            kafka_bootstrap_servers: "localhost:9092".to_string(),
            kafka_security_protocol: "PLAINTEXT".to_string(),
            kafka_sasl_mechanism: None,
            kafka_username: None,
            kafka_password: None,
            app_mapping_file: "config/app-mappings.yaml".to_string(),
            app_mapping_dir: "config/clusters".to_string(),
            poll_interval_secs: 5,
            rolling_window_minutes: 30,
            server_host: "0.0.0.0".to_string(),
            server_port: 8080,
            watermark_parallelism: 8,
            default_layout: "sankey".to_string(),
            log_level: "info".to_string(),
        }
    }

    #[test]
    fn test_default_config_validates() {
        let config = test_config();
        config.validate();
    }

    #[test]
    fn test_safe_subset_excludes_secrets() {
        let mut config = test_config();
        config.kafka_username = Some("admin".to_string());
        config.kafka_password = Some("secret".to_string());
        let safe = config.safe_subset();
        assert!(safe.get("kafka_username").is_none());
        assert!(safe.get("kafka_password").is_none());
        assert_eq!(safe["kafka_bootstrap_servers"], "localhost:9092");
    }

    #[test]
    fn test_debug_redacts_credentials() {
        let mut config = test_config();
        config.kafka_username = Some("admin".to_string());
        config.kafka_password = Some("secret".to_string());
        let debug_str = format!("{:?}", config);
        assert!(!debug_str.contains("admin"));
        assert!(!debug_str.contains("secret"));
        assert!(debug_str.contains("***"));
    }

    #[test]
    #[should_panic(expected = "Invalid KAFKA_SECURITY_PROTOCOL")]
    fn test_invalid_protocol_panics() {
        let mut config = test_config();
        config.kafka_security_protocol = "INVALID".to_string();
        config.validate();
    }

    #[test]
    #[should_panic(expected = "Invalid DEFAULT_LAYOUT")]
    fn test_invalid_layout_panics() {
        let mut config = test_config();
        config.default_layout = "graph".to_string();
        config.validate();
    }

    #[test]
    #[should_panic(expected = "KAFKA_SASL_MECHANISM is required")]
    fn test_sasl_requires_mechanism() {
        let mut config = test_config();
        config.kafka_security_protocol = "SASL_PLAINTEXT".to_string();
        config.kafka_sasl_mechanism = None;
        config.validate();
    }

    #[test]
    fn test_security_config_from_app_config_plaintext() {
        let config = test_config();
        let sec = SecurityConfig::from_app_config(&config);
        assert!(!sec.is_configured());
        assert!(sec.security_protocol.is_none());
    }

    #[test]
    fn test_security_config_from_app_config_sasl() {
        let mut config = test_config();
        config.kafka_security_protocol = "SASL_SSL".to_string();
        config.kafka_sasl_mechanism = Some("PLAIN".to_string());
        config.kafka_username = Some("key".to_string());
        config.kafka_password = Some("secret".to_string());
        let sec = SecurityConfig::from_app_config(&config);
        assert!(sec.is_configured());
        assert_eq!(sec.security_protocol.as_deref(), Some("SASL_SSL"));
        assert_eq!(sec.sasl_mechanism.as_deref(), Some("PLAIN"));
    }

    #[test]
    fn test_validate_brokers_ok() {
        assert!(validate_brokers("localhost:9092").is_ok());
        assert!(validate_brokers("broker1:9092,broker2:9093").is_ok());
        assert!(validate_brokers("pkc-xxx.us-east-1.aws.confluent.cloud:9092").is_ok());
    }

    #[test]
    fn test_validate_brokers_errors() {
        assert!(validate_brokers("").is_err());
        assert!(validate_brokers("   ").is_err());
        assert!(validate_brokers("localhost").is_err());
        assert!(validate_brokers("a:1,,b:2").is_err());
    }
}

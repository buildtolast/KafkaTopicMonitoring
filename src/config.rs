use clap::Parser;

/// KafkaWorkflow — Real-time Kafka topology & throughput visualization dashboard.
#[derive(Parser, Clone)]
#[command(name = "kfw", version, about)]
pub struct AppConfig {
    /// Comma-separated Kafka bootstrap servers.
    #[arg(long, env = "KAFKA_BOOTSTRAP_SERVERS", default_value = "localhost:9092")]
    pub kafka_bootstrap_servers: String,

    /// Comma-separated Jolokia JMX endpoints (host:port). Optional.
    #[arg(long, env = "KAFKA_JMX_ENDPOINTS")]
    pub kafka_jmx_endpoints: Option<String>,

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

    /// Path to application identity mapping YAML file.
    #[arg(long, env = "APP_MAPPING_FILE", default_value = "config/app-mappings.yaml")]
    pub app_mapping_file: String,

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
    }

    /// Return a safe subset of config (no secrets) for the /api/config endpoint.
    pub fn safe_subset(&self) -> serde_json::Value {
        serde_json::json!({
            "kafka_bootstrap_servers": self.kafka_bootstrap_servers,
            "kafka_jmx_endpoints": self.kafka_jmx_endpoints,
            "kafka_security_protocol": self.kafka_security_protocol,
            "app_mapping_file": self.app_mapping_file,
            "poll_interval_secs": self.poll_interval_secs,
            "rolling_window_minutes": self.rolling_window_minutes,
            "server_host": self.server_host,
            "server_port": self.server_port,
            "default_layout": self.default_layout,
            "log_level": self.log_level,
        })
    }
}

impl std::fmt::Debug for AppConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppConfig")
            .field("kafka_bootstrap_servers", &self.kafka_bootstrap_servers)
            .field("kafka_jmx_endpoints", &self.kafka_jmx_endpoints)
            .field("kafka_security_protocol", &self.kafka_security_protocol)
            .field("kafka_sasl_mechanism", &self.kafka_sasl_mechanism)
            .field("kafka_username", &self.kafka_username.as_ref().map(|_| "***"))
            .field("kafka_password", &self.kafka_password.as_ref().map(|_| "***"))
            .field("app_mapping_file", &self.app_mapping_file)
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
            kafka_jmx_endpoints: None,
            kafka_security_protocol: "PLAINTEXT".to_string(),
            kafka_sasl_mechanism: None,
            kafka_username: None,
            kafka_password: None,
            app_mapping_file: "config/app-mappings.yaml".to_string(),
            poll_interval_secs: 5,
            rolling_window_minutes: 30,
            server_host: "0.0.0.0".to_string(),
            server_port: 8080,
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
}

use actix_web::{HttpResponse, http::StatusCode};

/// Central error type for KafkaWorkflow.
#[derive(Debug, thiserror::Error)]
#[allow(dead_code)]
pub enum KfwError {
    /// Kafka client / protocol errors.
    #[error("Kafka error: {0}")]
    Kafka(String),

    /// JMX / Jolokia scraping errors.
    #[error("JMX error: {0}")]
    Jmx(String),

    /// Configuration errors.
    #[error("Config error: {0}")]
    Config(String),

    /// I/O errors (file system, network).
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// JSON serialization/deserialization errors.
    #[error("Serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    /// Database errors (SQLite).
    #[error("Database error: {0}")]
    Database(String),

    /// Catch-all internal errors.
    #[error("Internal error: {0}")]
    Internal(String),
}

impl actix_web::ResponseError for KfwError {
    fn status_code(&self) -> StatusCode {
        match self {
            KfwError::Config(_) => StatusCode::BAD_REQUEST,
            KfwError::Kafka(_) => StatusCode::SERVICE_UNAVAILABLE,
            KfwError::Jmx(_) => StatusCode::SERVICE_UNAVAILABLE,
            KfwError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
            KfwError::Serde(_) => StatusCode::INTERNAL_SERVER_ERROR,
            KfwError::Database(_) => StatusCode::INTERNAL_SERVER_ERROR,
            KfwError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse {
        let status = self.status_code();
        let body = serde_json::json!({
            "error": status.canonical_reason().unwrap_or("Unknown"),
            "message": self.to_string(),
        });
        HttpResponse::build(status).json(body)
    }
}

impl From<rdkafka::error::KafkaError> for KfwError {
    fn from(err: rdkafka::error::KafkaError) -> Self {
        KfwError::Kafka(err.to_string())
    }
}

impl From<reqwest::Error> for KfwError {
    fn from(err: reqwest::Error) -> Self {
        KfwError::Jmx(err.to_string())
    }
}

impl From<serde_yaml::Error> for KfwError {
    fn from(err: serde_yaml::Error) -> Self {
        KfwError::Config(format!("YAML parse error: {}", err))
    }
}

/// Convenience type alias for Results with KfwError.
pub type Result<T> = std::result::Result<T, KfwError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_kafka_error_status() {
        let err = KfwError::Kafka("connection refused".to_string());
        assert_eq!(
            actix_web::ResponseError::status_code(&err),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn test_config_error_status() {
        let err = KfwError::Config("invalid field".to_string());
        assert_eq!(
            actix_web::ResponseError::status_code(&err),
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn test_internal_error_status() {
        let err = KfwError::Internal("unexpected".to_string());
        assert_eq!(
            actix_web::ResponseError::status_code(&err),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn test_error_display() {
        let err = KfwError::Kafka("timeout".to_string());
        assert!(err.to_string().contains("timeout"));
    }

    #[test]
    fn test_from_io_error() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "file missing");
        let kfw_err: KfwError = io_err.into();
        assert!(matches!(kfw_err, KfwError::Io(_)));
    }
}

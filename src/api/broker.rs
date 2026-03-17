use crate::collector::admin_client::KafkaCollector;
use crate::collector::{CollectorGeneration, SharedClusterName, SharedTopicFilter};
use crate::config::{self, SecurityConfig, SharedSecurityConfig};
use crate::models::{AvailableTopicsResponse, BrokerRequest, BrokerResponse, TopicFilterRequest};

use actix_web::{web, HttpResponse};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::info;

/// GET /api/broker — get current broker address, auth status, and cluster name.
pub async fn get_broker(
    brokers: web::Data<Arc<RwLock<String>>>,
    security: web::Data<SharedSecurityConfig>,
    cluster_name: web::Data<SharedClusterName>,
) -> HttpResponse {
    let brokers = brokers.read().await;
    let sec = security.read().await;
    let cname = cluster_name.read().await;
    HttpResponse::Ok().json(BrokerResponse {
        brokers: brokers.clone(),
        auth_configured: sec.is_configured(),
        security_protocol: sec.security_protocol.clone(),
        cluster_name: cname.clone(),
    })
}

/// POST /api/broker — update broker address (and optionally auth) and signal
/// the collector to reconnect.
pub async fn set_broker(
    body: web::Json<BrokerRequest>,
    brokers: web::Data<Arc<RwLock<String>>>,
    security: web::Data<SharedSecurityConfig>,
    generation: web::Data<CollectorGeneration>,
    cluster_name: web::Data<SharedClusterName>,
) -> HttpResponse {
    let req = body.into_inner();

    // Validate broker address
    if let Err(e) = config::validate_brokers(&req.brokers) {
        return HttpResponse::BadRequest().json(serde_json::json!({ "error": e }));
    }

    // Build updated security config from request
    let new_security = SecurityConfig {
        security_protocol: req.security_protocol,
        sasl_mechanism: req.sasl_mechanism,
        sasl_username: req.sasl_username,
        sasl_password: req.sasl_password,
    };

    // Try creating a test collector to validate the connection params
    match KafkaCollector::new_from_security(&req.brokers, &new_security) {
        Ok(_) => {
            // Update shared broker address
            let mut brokers_lock = brokers.write().await;
            *brokers_lock = req.brokers.clone();
            drop(brokers_lock);

            // Update shared security config
            let mut sec_lock = security.write().await;
            *sec_lock = new_security;
            let auth_configured = sec_lock.is_configured();
            let protocol = sec_lock.security_protocol.clone();
            drop(sec_lock);

            // Update shared cluster name
            let mut cname_lock = cluster_name.write().await;
            *cname_lock = req.cluster_name.clone();
            let cname_val = cname_lock.clone();
            drop(cname_lock);

            // Bump generation to signal collector to recreate
            generation.fetch_add(1, Ordering::Relaxed);

            info!(
                brokers = %req.brokers,
                auth = auth_configured,
                cluster_name = ?cname_val,
                "Broker updated via API"
            );
            HttpResponse::Ok().json(BrokerResponse {
                brokers: req.brokers,
                auth_configured,
                security_protocol: protocol,
                cluster_name: cname_val,
            })
        }
        Err(e) => HttpResponse::BadRequest().json(serde_json::json!({
            "error": format!("Failed to connect to broker: {}", e)
        })),
    }
}

/// GET /api/topics/available — list all Kafka topics + currently tracked ones.
pub async fn get_available_topics(
    brokers: web::Data<Arc<RwLock<String>>>,
    security: web::Data<SharedSecurityConfig>,
    topic_filter: web::Data<SharedTopicFilter>,
) -> HttpResponse {
    let brokers_val = brokers.read().await.clone();
    let sec_val = security.read().await.clone();

    // Create a temporary collector to list topics
    let collector = match KafkaCollector::new_from_security(&brokers_val, &sec_val) {
        Ok(c) => c,
        Err(e) => {
            return HttpResponse::ServiceUnavailable().json(serde_json::json!({
                "error": format!("Cannot connect to broker: {}", e)
            }));
        }
    };

    match collector.list_available_topics() {
        Ok(available) => {
            let tracked: Vec<String> = topic_filter.read().await.iter().cloned().collect();
            HttpResponse::Ok().json(AvailableTopicsResponse { available, tracked })
        }
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Failed to list topics: {}", e)
        })),
    }
}

/// POST /api/topics/filter — enable or disable topic filtering.
pub async fn set_topic_filter(
    body: web::Json<TopicFilterRequest>,
    topic_filter: web::Data<SharedTopicFilter>,
) -> HttpResponse {
    let req = body.into_inner();

    // Validate topic names
    for topic in &req.topics {
        if topic.trim().is_empty() {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "error": "Topic name must not be empty"
            }));
        }
    }

    let mut filter = topic_filter.write().await;

    if req.enabled {
        for topic in &req.topics {
            filter.insert(topic.clone());
        }
    } else {
        for topic in &req.topics {
            filter.remove(topic);
        }
    }

    let current: Vec<String> = filter.iter().cloned().collect();
    drop(filter);

    info!(
        enabled = req.enabled,
        topics = ?req.topics,
        tracked_count = current.len(),
        "Topic filter updated"
    );

    HttpResponse::Ok().json(serde_json::json!({
        "tracked": current
    }))
}

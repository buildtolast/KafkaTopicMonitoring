pub mod identity;
pub mod topology;

use crate::models::{AppMappingConfig, KafkaSnapshot, TopologyGraph};

/// Build a complete topology graph from collected data.
///
/// This is the main entry point for the aggregation pipeline. It takes raw
/// data from the Kafka AdminClient (including watermark-based topic rates),
/// resolves application identities using the mapping config, and produces
/// the final graph.
pub fn build_topology(
    kafka_snapshot: &KafkaSnapshot,
    app_mappings: &AppMappingConfig,
) -> TopologyGraph {
    topology::build_topology(kafka_snapshot, app_mappings)
}

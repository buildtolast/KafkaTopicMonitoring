use crate::models::AppMappingConfig;
use glob_match::glob_match;
use tracing::debug;

/// Keywords that indicate the end of a service-name prefix in a group.id.
///
/// When one of these appears as a hyphen/underscore-delimited segment in a
/// consumer group ID, everything up to and including that segment is used as
/// the application name.  This allows automatic grouping of related consumers
/// (e.g. `zsor-calc-service-request-handler` and `zsor-calc-service-response`
/// both resolve to `zsor-calc-service`).
const SERVICE_KEYWORDS: &[&str] = &[
    "service", "svc", "app", "engine", "processor", "worker",
];

/// Resolve a human-readable application name from Kafka client metadata.
///
/// Walks the resolution chain (highest priority first):
///   1. Explicit mapping file (config/app-mappings.yaml) — match client_id, group_id, or principal
///   2. Service prefix extraction from group.id (keyword-based auto-grouping)
///   3. Strip common suffixes from group.id
///   4. client.id — fallback to raw client ID
///   5. "unknown"
///
/// The mapping file supports glob patterns (e.g. `order-svc-*` matches `order-svc-001`).
pub fn resolve_app_name(
    client_id: Option<&str>,
    group_id: Option<&str>,
    principal: Option<&str>,
    mappings: &AppMappingConfig,
) -> String {
    // 1. Try explicit mappings (highest priority)
    for mapping in &mappings.mappings {
        if matches_mapping(client_id, group_id, principal, &mapping.patterns) {
            debug!(
                "Resolved app '{}' via mapping (client_id={:?}, group_id={:?})",
                mapping.application.name, client_id, group_id
            );
            return mapping.application.name.clone();
        }
    }

    // 2. Try service-prefix extraction from group.id (keyword-based auto-grouping)
    if let Some(gid) = group_id {
        if let Some(prefix) = extract_service_prefix(gid) {
            debug!(
                "Resolved app '{}' via service prefix from group.id '{}'",
                prefix, gid
            );
            return prefix;
        }
    }

    // 3. Use group.id as app name (strip common suffixes for readability)
    if let Some(gid) = group_id {
        let cleaned = strip_common_suffixes(gid);
        if !cleaned.is_empty() {
            debug!(
                "Resolved app '{}' from group.id '{}'",
                cleaned, gid
            );
            return cleaned;
        }
    }

    // 4. Fallback: use client.id directly
    if let Some(cid) = client_id {
        debug!("Fallback to client.id '{}'", cid);
        return cid.to_string();
    }

    // 5. Last resort
    "unknown".to_string()
}

/// Resolve additional metadata (team, color, produce_topics) from mappings.
///
/// Called separately from `resolve_app_name` to populate optional metadata
/// fields on app nodes without duplicating the mapping walk logic.
pub fn resolve_app_metadata(
    client_id: Option<&str>,
    group_id: Option<&str>,
    principal: Option<&str>,
    mappings: &AppMappingConfig,
    team: &mut Option<String>,
    color: &mut Option<String>,
) {
    for mapping in &mappings.mappings {
        if matches_mapping(client_id, group_id, principal, &mapping.patterns) {
            *team = mapping.application.team.clone();
            *color = mapping.application.color.clone();
            return;
        }
    }
}

/// Resolve which topics an application produces to, from the mapping file.
///
/// Returns the `produce_topics` list from the first matching mapping rule.
/// Falls back to an empty list if no mapping matches or no produce_topics declared.
pub fn resolve_produce_topics(
    client_id: Option<&str>,
    group_id: Option<&str>,
    principal: Option<&str>,
    mappings: &AppMappingConfig,
) -> Vec<String> {
    for mapping in &mappings.mappings {
        if matches_mapping(client_id, group_id, principal, &mapping.patterns) {
            if !mapping.application.produce_topics.is_empty() {
                return mapping.application.produce_topics.clone();
            }
        }
    }
    Vec::new()
}

/// Check whether the given client metadata matches a mapping's patterns.
///
/// A mapping matches if ALL specified patterns match (logical AND).
/// Patterns use glob matching (e.g. `*`, `?`, `[abc]`).
fn matches_mapping(
    client_id: Option<&str>,
    group_id: Option<&str>,
    principal: Option<&str>,
    patterns: &crate::models::MappingPatterns,
) -> bool {
    let mut any_pattern_set = false;

    if let Some(ref pattern) = patterns.client_id {
        any_pattern_set = true;
        match client_id {
            Some(cid) => {
                if !glob_match(pattern, cid) {
                    return false;
                }
            }
            None => return false,
        }
    }

    if let Some(ref pattern) = patterns.group_id {
        any_pattern_set = true;
        match group_id {
            Some(gid) => {
                if !glob_match(pattern, gid) {
                    return false;
                }
            }
            None => return false,
        }
    }

    if let Some(ref pattern) = patterns.principal {
        any_pattern_set = true;
        match principal {
            Some(pr) => {
                if !glob_match(pattern, pr) {
                    return false;
                }
            }
            None => return false,
        }
    }

    // Only match if at least one pattern was specified
    any_pattern_set
}

/// Strip common consumer group suffixes to derive a cleaner app name.
///
/// Examples:
///   - "order-service-consumer" -> "order-service"
///   - "payment-cg" -> "payment"
///   - "analytics-consumer-group" -> "analytics"
fn strip_common_suffixes(group_id: &str) -> String {
    let suffixes = [
        "-consumer-group",
        "-consumer",
        "-cg",
        "-group",
        "_consumer_group",
        "_consumer",
        "_cg",
        "_group",
    ];

    let mut result = group_id.to_string();
    for suffix in &suffixes {
        if let Some(stripped) = result.strip_suffix(suffix) {
            result = stripped.to_string();
            break;
        }
    }
    result
}

/// Extract a meaningful service-name prefix from a group.id by scanning for
/// the last occurrence of a service keyword in the delimited segments.
///
/// Returns `Some(prefix)` if a keyword is found with at least one segment
/// before it, `None` otherwise (falling through to suffix stripping).
///
/// Examples:
///   - "zsor-calc-service-calc-request-increment" → Some("zsor-calc-service")
///   - "payment-service-consumer" → Some("payment-service")
///   - "order-svc-001" → Some("order-svc")
///   - "analytics-engine-events" → Some("analytics-engine")
///   - "order-consumer-group" → None (no service keyword)
fn extract_service_prefix(group_id: &str) -> Option<String> {
    let segments: Vec<&str> = group_id
        .split(|c: char| c == '-' || c == '_')
        .collect();

    // Find the LAST occurrence of any service keyword (case-insensitive)
    let mut last_keyword_index: Option<usize> = None;
    for (i, seg) in segments.iter().enumerate() {
        if SERVICE_KEYWORDS
            .iter()
            .any(|kw| kw.eq_ignore_ascii_case(seg))
        {
            last_keyword_index = Some(i);
        }
    }

    let idx = last_keyword_index?;

    // Must have at least one segment before the keyword
    if idx == 0 {
        return None;
    }

    // Reconstruct from the original string: walk separators to find the byte
    // offset at the end of segments[idx], preserving original `-` or `_`.
    let mut sep_count = 0;
    let mut end_byte = 0;
    for (i, ch) in group_id.char_indices() {
        if ch == '-' || ch == '_' {
            if sep_count == idx {
                // We've reached the separator AFTER segments[idx]; stop.
                break;
            }
            sep_count += 1;
        }
        end_byte = i + ch.len_utf8();
    }

    let prefix = &group_id[..end_byte];
    if prefix.is_empty() {
        None
    } else {
        Some(prefix.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{AppIdentity, AppMapping, AppMappingConfig, MappingPatterns};

    fn test_mappings() -> AppMappingConfig {
        AppMappingConfig {
            mappings: vec![
                AppMapping {
                    patterns: MappingPatterns {
                        client_id: Some("order-svc-*".to_string()),
                        group_id: None,
                        principal: None,
                    },
                    application: AppIdentity {
                        name: "Order Service".to_string(),
                        team: Some("commerce".to_string()),
                        color: Some("#3B82F6".to_string()),
                        produce_topics: vec!["orders".to_string(), "order-events".to_string()],
                    },
                },
                AppMapping {
                    patterns: MappingPatterns {
                        client_id: None,
                        group_id: Some("payment-*".to_string()),
                        principal: None,
                    },
                    application: AppIdentity {
                        name: "Payment Service".to_string(),
                        team: Some("fintech".to_string()),
                        color: None,
                        produce_topics: vec!["payments".to_string()],
                    },
                },
                AppMapping {
                    patterns: MappingPatterns {
                        client_id: None,
                        group_id: None,
                        principal: Some("User:inventory-*".to_string()),
                    },
                    application: AppIdentity {
                        name: "Inventory App".to_string(),
                        team: None,
                        color: None,
                        produce_topics: Vec::new(),
                    },
                },
            ],
        }
    }

    #[test]
    fn test_resolve_via_client_id_pattern() {
        let mappings = test_mappings();
        let name = resolve_app_name(Some("order-svc-001"), None, None, &mappings);
        assert_eq!(name, "Order Service");
    }

    #[test]
    fn test_resolve_via_group_id_pattern() {
        let mappings = test_mappings();
        let name = resolve_app_name(None, Some("payment-consumer"), None, &mappings);
        assert_eq!(name, "Payment Service");
    }

    #[test]
    fn test_resolve_via_principal_pattern() {
        let mappings = test_mappings();
        let name = resolve_app_name(None, None, Some("User:inventory-app"), &mappings);
        assert_eq!(name, "Inventory App");
    }

    #[test]
    fn test_fallback_to_group_id() {
        let mappings = test_mappings();
        let name = resolve_app_name(
            Some("unknown-client"),
            Some("analytics-consumer-group"),
            None,
            &mappings,
        );
        assert_eq!(name, "analytics");
    }

    #[test]
    fn test_fallback_to_client_id() {
        let mappings = test_mappings();
        let name = resolve_app_name(Some("rdkafka-abc123"), None, None, &mappings);
        assert_eq!(name, "rdkafka-abc123");
    }

    #[test]
    fn test_fallback_to_unknown() {
        let mappings = test_mappings();
        let name = resolve_app_name(None, None, None, &mappings);
        assert_eq!(name, "unknown");
    }

    #[test]
    fn test_strip_consumer_group_suffix() {
        assert_eq!(strip_common_suffixes("order-service-consumer"), "order-service");
        assert_eq!(strip_common_suffixes("payment-cg"), "payment");
        assert_eq!(
            strip_common_suffixes("analytics-consumer-group"),
            "analytics"
        );
        assert_eq!(strip_common_suffixes("plain-app"), "plain-app");
    }

    #[test]
    fn test_resolve_produce_topics() {
        let mappings = test_mappings();
        let topics = resolve_produce_topics(Some("order-svc-001"), None, None, &mappings);
        assert_eq!(topics, vec!["orders", "order-events"]);

        // No produce_topics declared for Inventory App
        let topics = resolve_produce_topics(None, None, Some("User:inventory-001"), &mappings);
        assert!(topics.is_empty());

        // No mapping match at all
        let topics = resolve_produce_topics(Some("unknown"), None, None, &mappings);
        assert!(topics.is_empty());
    }

    #[test]
    fn test_mapping_requires_all_patterns() {
        let mappings = AppMappingConfig {
            mappings: vec![AppMapping {
                patterns: MappingPatterns {
                    client_id: Some("order-svc-*".to_string()),
                    group_id: Some("order-*".to_string()),
                    principal: None,
                },
                application: AppIdentity {
                    name: "Order Service".to_string(),
                    team: None,
                    color: None,
                    produce_topics: Vec::new(),
                },
            }],
        };

        // Should NOT match if only client_id matches but group_id doesn't
        let name = resolve_app_name(
            Some("order-svc-001"),
            Some("unrelated-group"),
            None,
            &mappings,
        );
        assert_ne!(name, "Order Service");

        // Should match when both patterns match
        let name = resolve_app_name(
            Some("order-svc-001"),
            Some("order-consumer"),
            None,
            &mappings,
        );
        assert_eq!(name, "Order Service");
    }

    #[test]
    fn test_resolve_metadata() {
        let mappings = test_mappings();
        let mut team = None;
        let mut color = None;
        resolve_app_metadata(
            Some("order-svc-001"),
            None,
            None,
            &mappings,
            &mut team,
            &mut color,
        );
        assert_eq!(team, Some("commerce".to_string()));
        assert_eq!(color, Some("#3B82F6".to_string()));
    }

    // ── Service prefix extraction tests ──

    #[test]
    fn test_extract_service_prefix_basic() {
        assert_eq!(
            extract_service_prefix("zsor-calc-service-calc-request-increment"),
            Some("zsor-calc-service".to_string())
        );
    }

    #[test]
    fn test_extract_service_prefix_with_consumer_suffix() {
        assert_eq!(
            extract_service_prefix("payment-service-consumer"),
            Some("payment-service".to_string())
        );
    }

    #[test]
    fn test_extract_service_prefix_svc() {
        assert_eq!(
            extract_service_prefix("order-svc-001"),
            Some("order-svc".to_string())
        );
    }

    #[test]
    fn test_extract_service_prefix_engine() {
        assert_eq!(
            extract_service_prefix("analytics-engine-events"),
            Some("analytics-engine".to_string())
        );
    }

    #[test]
    fn test_extract_service_prefix_worker() {
        assert_eq!(
            extract_service_prefix("data-pipeline-worker-partitioner"),
            Some("data-pipeline-worker".to_string())
        );
    }

    #[test]
    fn test_extract_service_prefix_processor() {
        assert_eq!(
            extract_service_prefix("event-processor-handler-v2"),
            Some("event-processor".to_string())
        );
    }

    #[test]
    fn test_extract_service_prefix_no_keyword() {
        assert_eq!(extract_service_prefix("order-consumer-group"), None);
    }

    #[test]
    fn test_extract_service_prefix_keyword_at_start() {
        assert_eq!(extract_service_prefix("service-handler"), None);
    }

    #[test]
    fn test_extract_service_prefix_underscore_separator() {
        assert_eq!(
            extract_service_prefix("zsor_calc_service_calc_request"),
            Some("zsor_calc_service".to_string())
        );
    }

    #[test]
    fn test_extract_service_prefix_last_keyword_wins() {
        assert_eq!(
            extract_service_prefix("my-svc-data-processing-service-handler"),
            Some("my-svc-data-processing-service".to_string())
        );
    }

    #[test]
    fn test_resolve_uses_service_prefix() {
        let mappings = AppMappingConfig { mappings: vec![] };
        let name = resolve_app_name(
            Some("rdkafka-001"),
            Some("zsor-calc-service-calc-request-increment"),
            None,
            &mappings,
        );
        assert_eq!(name, "zsor-calc-service");
    }

    #[test]
    fn test_resolve_explicit_mapping_overrides_prefix() {
        let mappings = test_mappings();
        let name = resolve_app_name(
            Some("order-svc-001"),
            Some("zsor-calc-service-handler"),
            None,
            &mappings,
        );
        assert_eq!(name, "Order Service");
    }

    #[test]
    fn test_resolve_prefix_fallback_to_suffix_strip() {
        let mappings = AppMappingConfig { mappings: vec![] };
        let name = resolve_app_name(
            None,
            Some("analytics-consumer-group"),
            None,
            &mappings,
        );
        assert_eq!(name, "analytics");
    }

    #[test]
    fn test_related_consumers_group_together() {
        let mappings = AppMappingConfig { mappings: vec![] };
        let name1 = resolve_app_name(
            None,
            Some("zsor-calc-service-calc-request-increment"),
            None,
            &mappings,
        );
        let name2 = resolve_app_name(
            None,
            Some("zsor-calc-service-calc-response-handler"),
            None,
            &mappings,
        );
        assert_eq!(name1, "zsor-calc-service");
        assert_eq!(name2, "zsor-calc-service");
        assert_eq!(name1, name2);
    }
}

//! D2 registry records, as rest.li writes them to ZooKeeper.
//!
//! Layout under the registry root (Venice uses `/d2`):
//!
//! - `services/<service>`: the service record. Its `clusterName` names the cluster whose hosts
//!   serve the service, `path` is a prefix for every request path, `prioritizedSchemes` lists the
//!   acceptable URI schemes in order of preference, and `banned` lists hosts to skip, which this
//!   client honours and rest.li in effect ignores (see [`D2Service`]).
//! - `clusters/<cluster>`: the cluster record. Its `bannedUris` lists hosts to skip for every
//!   service of the cluster.
//! - `uris/<cluster>/<child>`: one ephemeral node per announced host. Each holds that host's URI
//!   and its weight in the default partition, under `partitionDesc` and, from older writers, also
//!   under `weights`.
//!
//! Field names and fallbacks follow rest.li's `ServicePropertiesJsonSerializer`,
//! `ClusterPropertiesJsonSerializer` and `UriPropertiesJsonSerializer`; host selection follows
//! `SimpleLoadBalancer`, which sends a request to the host URI followed by the service path and
//! the request path.

use crate::discovery::{Endpoint, EndpointSet};
use crate::error::{VeniceError, VeniceResult};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Partition id of unpartitioned D2 clusters, which is what Venice announces.
const DEFAULT_PARTITION: &str = "0";

/// The parts of a D2 service record that host selection needs.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct D2Service {
    pub(crate) cluster_name: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    prioritized_schemes: Option<Vec<String>>,
    /// Hosts the service is not to use. rest.li writes this field as `banned` and reads it as
    /// `bannedUris`; this client accepts both and skips the hosts listed.
    ///
    /// rest.li in effect never skips them: its reader puts the listed strings into a `Set<URI>`
    /// through an unchecked cast (`ServicePropertiesJsonSerializer.java:238-239`,
    /// `PropertyUtil.java:69`), so `ServiceProperties.isBanned(URI)`
    /// (`ServiceProperties.java:269`) never matches. It converts cluster bans to URIs
    /// (`ClusterPropertiesJsonSerializer.java:121-123`), so those it does apply.
    #[serde(default, alias = "bannedUris")]
    banned: Option<Vec<String>>,
}

impl D2Service {
    pub(crate) fn parse(service_name: &str, bytes: &[u8]) -> VeniceResult<Self> {
        serde_json::from_slice(bytes).map_err(|e| {
            VeniceError::ServiceDiscovery(format!(
                "invalid D2 service record for '{service_name}': {e}"
            ))
        })
    }

    /// The hosts that serve this service, given its cluster's record and the URI records
    /// announced for that cluster.
    ///
    /// Records are merged in order, so a later record for the same URI replaces an earlier one.
    /// Hosts banned by the cluster are skipped, as in rest.li, and so are hosts banned by the
    /// service, which rest.li in effect does not skip (see `banned`). Of the remaining hosts, only
    /// those with the first scheme in `prioritizedSchemes` that has any hosts are kept; a service
    /// that lists no schemes has no usable hosts, as in rest.li. Unless `https` says the client
    /// can send `https` requests, the `https` scheme is passed over, as rest.li passes it over
    /// when SSL is not enabled. If only otherwise eligible HTTPS hosts remain, mark the empty
    /// set as a TLS mismatch, distinct from a service without hosts. Without a cluster record
    /// there are no usable hosts either: rest.li fails such requests (`PEGA_1008`).
    pub(crate) fn endpoints<'a>(
        &self,
        cluster: Option<&D2Cluster>,
        records: impl IntoIterator<Item = &'a D2Uris>,
        https: bool,
    ) -> EndpointSet {
        let Some(cluster) = cluster else {
            return EndpointSet::default();
        };
        let mut weights = BTreeMap::new();
        for record in records {
            for (uri, weight) in record.host_weights() {
                weights.insert(trim_trailing_slash(uri).to_string(), weight);
            }
        }
        let banned: HashSet<&str> = self
            .banned
            .iter()
            .chain(&cluster.banned_uris)
            .flatten()
            .map(|uri| trim_trailing_slash(uri))
            .collect();
        let path = self.service_path();
        let mut skipped_https_hosts = false;
        for scheme in self.prioritized_schemes.iter().flatten() {
            let set = EndpointSet::new(
                weights
                    .iter()
                    .filter(|(uri, _)| !banned.contains(uri.as_str()))
                    .filter(|(uri, _)| has_scheme(uri, scheme))
                    .map(|(uri, weight)| Endpoint::new(format!("{uri}{path}"), *weight)),
            );
            if set.is_empty() {
                continue;
            }
            // Java: SimpleLoadBalancerState.getStrategiesForService skips "https" when SSL is not
            // enabled.
            if !https && is_https(scheme) {
                skipped_https_hosts = true;
                continue;
            }
            return set;
        }
        if skipped_https_hosts {
            EndpointSet::tls_mismatch()
        } else {
            EndpointSet::default()
        }
    }

    /// The service path without a trailing `/`, or an empty string when it is `/` or unset.
    fn service_path(&self) -> String {
        let path = self.path.as_deref().unwrap_or("").trim_matches('/');
        if path.is_empty() {
            String::new()
        } else {
            format!("/{path}")
        }
    }

    /// One line for error messages and logs. `https` is as for [`Self::endpoints`].
    pub(crate) fn describe(&self, cluster: Option<&D2Cluster>, https: bool) -> String {
        let cluster_bans = match cluster {
            Some(cluster) => format!(
                "{} banned by the cluster",
                cluster.banned_uris.as_ref().map_or(0, Vec::len)
            ),
            None => "no cluster record".to_string(),
        };
        let schemes = self.prioritized_schemes.as_deref().unwrap_or_default();
        let skipped = if !https && schemes.iter().any(|scheme| is_https(scheme)) {
            " (https skipped: the HTTP client cannot send https requests)"
        } else {
            ""
        };
        format!(
            "cluster '{}', schemes {schemes:?}{skipped}, {} banned by the service, {cluster_bans}",
            self.cluster_name,
            self.banned.as_ref().map_or(0, Vec::len)
        )
    }
}

/// The part of a D2 cluster record that host selection needs.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct D2Cluster {
    /// Unlike the service record's `banned`, rest.li reads this field only as `bannedUris`.
    #[serde(default)]
    banned_uris: Option<Vec<String>>,
}

impl D2Cluster {
    pub(crate) fn parse(cluster_name: &str, bytes: &[u8]) -> VeniceResult<Self> {
        serde_json::from_slice(bytes).map_err(|e| {
            VeniceError::ServiceDiscovery(format!(
                "invalid D2 cluster record for '{cluster_name}': {e}"
            ))
        })
    }
}

/// The parts of a D2 URI record (one announced host) that host selection needs.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct D2Uris {
    #[serde(default)]
    partition_desc: Option<HashMap<String, HashMap<String, PartitionData>>>,
    #[serde(default)]
    weights: Option<HashMap<String, f64>>,
}

#[derive(Debug, Clone, Deserialize)]
struct PartitionData {
    weight: f64,
}

impl D2Uris {
    pub(crate) fn parse(node_path: &str, bytes: &[u8]) -> VeniceResult<Self> {
        serde_json::from_slice(bytes).map_err(|e| {
            VeniceError::ServiceDiscovery(format!("invalid D2 URI record at '{node_path}': {e}"))
        })
    }

    /// Each host URI with its weight in the default partition. `partitionDesc` wins over
    /// `weights` when both are present; hosts not in the default partition are skipped.
    fn host_weights(&self) -> Vec<(&str, f64)> {
        match &self.partition_desc {
            Some(partitions) if !partitions.is_empty() => partitions
                .iter()
                .filter_map(|(uri, by_partition)| {
                    by_partition
                        .get(DEFAULT_PARTITION)
                        .map(|data| (uri.as_str(), data.weight))
                })
                .collect(),
            _ => self
                .weights
                .iter()
                .flatten()
                .map(|(uri, weight)| (uri.as_str(), *weight))
                .collect(),
        }
    }
}

fn trim_trailing_slash(uri: &str) -> &str {
    uri.trim_end_matches('/')
}

fn has_scheme(uri: &str, scheme: &str) -> bool {
    uri.split_once("://")
        .is_some_and(|(s, _)| s.eq_ignore_ascii_case(scheme))
}

fn is_https(scheme: &str) -> bool {
    scheme.eq_ignore_ascii_case("https")
}

#[cfg(test)]
mod tests {
    use super::*;

    // Records written to ZooKeeper by rest.li 29.31.0 through OSS Venice's D2ConfigUtils.
    const DISCOVERY_SERVICE: &str =
        include_str!("../../testdata/d2/services/venice-discovery.json");
    const SERVER_SERVICE: &str =
        include_str!("../../testdata/d2/services/venice-server-cluster0-d2.json");
    const SECURE_SERVICE: &str = include_str!("../../testdata/d2/services/venice-secure-d2.json");
    const DISCOVERY_CLUSTER: &str =
        include_str!("../../testdata/d2/clusters/venice-discovery_d2_cluster.json");
    const SERVER_CLUSTER: &str =
        include_str!("../../testdata/d2/clusters/venice-server-cluster0-d2_d2_cluster.json");
    // The same cluster record after banning http://127.0.0.1:17002 in it, also written by rest.li.
    const SERVER_CLUSTER_BANNED: &str =
        include_str!("../../testdata/d2/clusters/venice-server-cluster0-d2_d2_cluster.banned.json");
    const ROUTER_URI: &str = include_str!(
        "../../testdata/d2/uris/venice-discovery_d2_cluster/ephemoral-0000000000.json"
    );
    const SERVER_URI_1: &str = include_str!(
        "../../testdata/d2/uris/venice-server-cluster0-d2_d2_cluster/ephemoral-0000000000.json"
    );
    const SERVER_URI_2: &str = include_str!(
        "../../testdata/d2/uris/venice-server-cluster0-d2_d2_cluster/ephemoral-0000000001.json"
    );
    const SECURE_HTTPS_URI: &str = include_str!(
        "../../testdata/d2/uris/venice-secure-d2_d2_cluster/ephemoral-0000000000.json"
    );
    const SECURE_HTTP_URI: &str = include_str!(
        "../../testdata/d2/uris/venice-secure-d2_d2_cluster/ephemoral-0000000001.json"
    );

    fn service(json: &str) -> D2Service {
        D2Service::parse("svc", json.as_bytes()).unwrap()
    }

    fn cluster(json: &str) -> D2Cluster {
        D2Cluster::parse("c", json.as_bytes()).unwrap()
    }

    fn uris(json: &str) -> D2Uris {
        D2Uris::parse("/d2/uris/c/ephemoral-0", json.as_bytes()).unwrap()
    }

    /// Host selection for a cluster whose record bans nothing.
    fn endpoints<'a>(
        service: &D2Service,
        records: impl IntoIterator<Item = &'a D2Uris>,
    ) -> EndpointSet {
        service.endpoints(Some(&D2Cluster::default()), records, true)
    }

    fn hosts(set: &EndpointSet) -> Vec<(String, f64)> {
        set.endpoints()
            .iter()
            .map(|e| (e.base_url().to_string(), e.weight()))
            .collect()
    }

    #[test]
    fn records_written_by_restli_resolve_to_their_hosts() {
        let discovery = service(DISCOVERY_SERVICE);
        assert_eq!(discovery.cluster_name, "venice-discovery_d2_cluster");
        let set = discovery.endpoints(Some(&cluster(DISCOVERY_CLUSTER)), [&uris(ROUTER_URI)], true);
        assert_eq!(hosts(&set), [("http://127.0.0.1:17777".to_string(), 1.0)]);

        let server = service(SERVER_SERVICE);
        assert_eq!(server.cluster_name, "venice-server-cluster0-d2_d2_cluster");
        let set = server.endpoints(
            Some(&cluster(SERVER_CLUSTER)),
            [&uris(SERVER_URI_1), &uris(SERVER_URI_2)],
            true,
        );
        assert_eq!(
            hosts(&set),
            [
                ("http://127.0.0.1:17001".to_string(), 1.0),
                ("http://127.0.0.1:17002".to_string(), 2.5)
            ]
        );
    }

    #[test]
    fn first_prioritized_scheme_with_hosts_wins() {
        // venice-secure-d2 lists ["https", "http"] and has one host of each.
        let secure = service(SECURE_SERVICE);
        let both = [uris(SECURE_HTTPS_URI), uris(SECURE_HTTP_URI)];
        assert_eq!(
            hosts(&endpoints(&secure, &both)),
            [("https://127.0.0.1:17443".to_string(), 1.0)]
        );
        // A client that cannot send https requests uses the next scheme, as rest.li does when SSL
        // is not enabled.
        let no_tls = secure.endpoints(Some(&D2Cluster::default()), &both, false);
        assert_eq!(
            hosts(&no_tls),
            [("http://127.0.0.1:17080".to_string(), 1.0)]
        );
        assert!(!no_tls.requires_tls());
        let https_only =
            service(r#"{"clusterName":"c","path":"/","prioritizedSchemes":["https"]}"#);
        let mismatch = https_only.endpoints(Some(&D2Cluster::default()), &both, false);
        assert!(mismatch.is_empty() && mismatch.requires_tls());
        let cluster_with_ban = D2Cluster {
            banned_uris: Some(vec!["https://127.0.0.1:17443".to_string()]),
        };
        let no_usable_hosts = https_only.endpoints(Some(&cluster_with_ban), &both, false);
        assert!(no_usable_hosts.is_empty() && !no_usable_hosts.requires_tls());
        assert!(
            https_only
                .describe(None, false)
                .contains("https skipped: the HTTP client cannot send https requests")
        );
        // Without the https host, the http host is used.
        assert_eq!(
            hosts(&endpoints(&secure, [&uris(SECURE_HTTP_URI)])),
            [("http://127.0.0.1:17080".to_string(), 1.0)]
        );
        // A service that only accepts http never uses an https host.
        let http_only = service(SERVER_SERVICE);
        assert!(endpoints(&http_only, [&uris(SECURE_HTTPS_URI)]).is_empty());
    }

    #[test]
    fn service_without_schemes_has_no_hosts() {
        let none = service(r#"{"clusterName":"c","path":"/"}"#);
        assert!(endpoints(&none, [&uris(ROUTER_URI)]).is_empty());
        assert!(
            none.describe(Some(&D2Cluster::default()), true)
                .contains("schemes []")
        );
    }

    #[test]
    fn banned_hosts_are_skipped_under_either_field_name() {
        let record = [uris(SERVER_URI_1), uris(SERVER_URI_2)];
        for field in ["banned", "bannedUris"] {
            let svc = service(&format!(
                r#"{{"clusterName":"c","path":"/","prioritizedSchemes":["http"],"{field}":["http://127.0.0.1:17002/"]}}"#
            ));
            assert_eq!(
                hosts(&endpoints(&svc, &record)),
                [("http://127.0.0.1:17001".to_string(), 1.0)],
                "{field}"
            );
        }
    }

    #[test]
    fn cluster_bans_apply_together_with_service_bans() {
        let server = service(SERVER_SERVICE);
        let record = [uris(SERVER_URI_1), uris(SERVER_URI_2)];
        let banned = cluster(SERVER_CLUSTER_BANNED);
        assert_eq!(
            hosts(&server.endpoints(Some(&banned), &record, true)),
            [("http://127.0.0.1:17001".to_string(), 1.0)]
        );
        // A host is skipped when either record bans it.
        let svc = service(
            r#"{"clusterName":"c","path":"/","prioritizedSchemes":["http"],"banned":["http://127.0.0.1:17001"]}"#,
        );
        assert!(svc.endpoints(Some(&banned), &record, true).is_empty());
        // rest.li reads cluster bans only from `bannedUris`.
        let other_field = cluster(r#"{"banned":["http://127.0.0.1:17002"]}"#);
        assert_eq!(server.endpoints(Some(&other_field), &record, true).len(), 2);
    }

    #[test]
    fn service_has_no_hosts_without_a_cluster_record() {
        let server = service(SERVER_SERVICE);
        assert!(
            server
                .endpoints(None, [&uris(SERVER_URI_1), &uris(SERVER_URI_2)], true)
                .is_empty()
        );
        assert!(server.describe(None, true).contains("no cluster record"));
    }

    #[test]
    fn service_path_is_inserted_between_host_and_request_path() {
        for (path, expected) in [
            (r#""/""#, "http://127.0.0.1:17777"),
            (r#""""#, "http://127.0.0.1:17777"),
            ("null", "http://127.0.0.1:17777"),
            (r#""/venice/""#, "http://127.0.0.1:17777/venice"),
            (r#""venice""#, "http://127.0.0.1:17777/venice"),
        ] {
            let svc = service(&format!(
                r#"{{"clusterName":"c","path":{path},"prioritizedSchemes":["http"]}}"#
            ));
            let set = endpoints(&svc, [&uris(ROUTER_URI)]);
            assert_eq!(set.endpoints()[0].base_url(), expected, "path {path}");
            assert_eq!(
                set.endpoints()[0].url_for("/discover_cluster/s"),
                format!("{expected}/discover_cluster/s")
            );
        }
    }

    #[test]
    fn partition_desc_wins_over_weights_and_other_partitions_are_skipped() {
        let svc = service(SERVER_SERVICE);
        let record = uris(
            r#"{"clusterName":"c",
                "partitionDesc":{"http://a:1":{"0":{"weight":3.0}},"http://b:1":{"5":{"weight":1.0}}},
                "weights":{"http://a:1":9.0,"http://b:1":9.0}}"#,
        );
        assert_eq!(
            hosts(&endpoints(&svc, [&record])),
            [("http://a:1".to_string(), 3.0)]
        );
    }

    #[test]
    fn weights_are_used_when_partition_desc_is_missing_or_empty() {
        let svc = service(SERVER_SERVICE);
        for json in [
            r#"{"clusterName":"c","weights":{"http://a:1":2.0}}"#,
            r#"{"clusterName":"c","partitionDesc":{},"weights":{"http://a:1":2.0}}"#,
            r#"{"clusterName":"c","partitionDesc":null,"weights":{"http://a:1":2.0}}"#,
        ] {
            assert_eq!(
                hosts(&endpoints(&svc, [&uris(json)])),
                [("http://a:1".to_string(), 2.0)],
                "{json}"
            );
        }
    }

    #[test]
    fn later_record_for_the_same_host_replaces_the_earlier_one() {
        let svc = service(SERVER_SERVICE);
        let first = uris(r#"{"partitionDesc":{"http://a:1":{"0":{"weight":1.0}}}}"#);
        let second = uris(r#"{"partitionDesc":{"http://a:1/":{"0":{"weight":4.0}}}}"#);
        assert_eq!(
            hosts(&endpoints(&svc, [&first, &second])),
            [("http://a:1".to_string(), 4.0)]
        );
    }

    #[test]
    fn malformed_records_are_service_discovery_errors() {
        let error = D2Service::parse("svc", b"{\"path\":\"/\"}").unwrap_err();
        assert!(
            matches!(&error, VeniceError::ServiceDiscovery(m) if m.contains("'svc'")),
            "{error}"
        );
        let error = D2Uris::parse("/d2/uris/c/x", b"not json").unwrap_err();
        assert!(
            matches!(&error, VeniceError::ServiceDiscovery(m) if m.contains("/d2/uris/c/x")),
            "{error}"
        );
        let error =
            D2Uris::parse("/d2/uris/c/x", br#"{"weights":{"http://a:1":"1.0"}}"#).unwrap_err();
        assert!(matches!(error, VeniceError::ServiceDiscovery(_)));
        let error = D2Cluster::parse("c", br#"{"bannedUris":"http://a:1"}"#).unwrap_err();
        assert!(
            matches!(&error, VeniceError::ServiceDiscovery(m) if m.contains("'c'")),
            "{error}"
        );
    }
}

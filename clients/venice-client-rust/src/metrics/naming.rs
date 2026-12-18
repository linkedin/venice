//! How metric names and attribute keys are written on the wire.
//!
//! The client defines every metric name and attribute key in `snake_case`
//! (`venice.fast_client.call_count`, `venice.store.name`), the form the
//! OpenTelemetry naming guidelines and the Java client's metric definitions
//! use. [`MetricNamingFormat`] selects how those names are rendered when the
//! instruments are created; it applies the same transformation as the Java
//! client's `VeniceOpenTelemetryMetricNamingFormat.transformMetricName`, so a
//! Rust and a Java client configured with the same format emit the same names.

use std::borrow::Cow;
use std::sync::{Arc, OnceLock};

use opentelemetry::global;
use opentelemetry::metrics::{Meter, MeterProvider};

use super::*;

/// Default name of the OpenTelemetry meter (instrumentation scope) the client
/// records into. Set another one with
/// [`ClientConfigBuilder::meter_name`](crate::config::ClientConfigBuilder::meter_name).
///
/// **Java**: `VeniceOpenTelemetryMetricsRepository` names its meter after the
/// metric prefix, `venice.` followed by `ClientType.FAST_CLIENT.getMetricsPrefix()`
/// for the fast client, in the configured naming format. This is that name in
/// the default `snake_case` format.
pub const DEFAULT_METER_NAME: &str = "venice.fast_client";

/// How metric names and attribute keys are written on the wire.
///
/// Attribute values are never transformed.
///
/// | Format | Metric name | Attribute key |
/// |--------|-------------|---------------|
/// | [`Snake`](Self::Snake) (default) | `venice.fast_client.call_count` | `http.response.status_code` |
/// | [`Camel`](Self::Camel) | `venice.fastClient.callCount` | `http.response.statusCode` |
/// | [`Pascal`](Self::Pascal) | `Venice.FastClient.CallCount` | `Http.Response.StatusCode` |
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum MetricNamingFormat {
    /// Names as defined, for example `venice.fast_client.call_count`.
    #[default]
    Snake,
    /// Camel case within each `.`-separated segment, for example
    /// `venice.fastClient.callCount`.
    Camel,
    /// Pascal case within each `.`-separated segment, for example
    /// `Venice.FastClient.CallCount`.
    Pascal,
}

impl MetricNamingFormat {
    /// Render a `snake_case` name in this format.
    ///
    /// [`Snake`](Self::Snake) returns the name unchanged. The other formats
    /// split the name into `.`-separated segments and each segment into
    /// `_`-separated parts, upper-case the first letter of the parts
    /// ([`Pascal`](Self::Pascal): every part; [`Camel`](Self::Camel): every
    /// part except the first one of each segment), and join the parts with
    /// nothing and the segments with `.`. As with Java's `String.split`, empty
    /// segments and parts at the end of a name are dropped.
    ///
    /// Only ASCII letters are upper-cased; the client's names are ASCII.
    ///
    /// ```
    /// use venice_client::metrics::MetricNamingFormat;
    ///
    /// let name = "http.response.status_code";
    /// assert_eq!(MetricNamingFormat::Snake.transform(name), "http.response.status_code");
    /// assert_eq!(MetricNamingFormat::Camel.transform(name), "http.response.statusCode");
    /// assert_eq!(MetricNamingFormat::Pascal.transform(name), "Http.Response.StatusCode");
    /// ```
    pub fn transform(self, name: &str) -> String {
        if self == Self::Snake {
            return name.to_owned();
        }
        let mut segments = Vec::new();
        for segment in java_split(name, '.') {
            let mut rendered = String::with_capacity(segment.len());
            for (index, part) in java_split(segment, '_').into_iter().enumerate() {
                if self == Self::Pascal || index > 0 {
                    let mut chars = part.chars();
                    if let Some(first) = chars.next() {
                        rendered.push(first.to_ascii_uppercase());
                        rendered.push_str(chars.as_str());
                    }
                } else {
                    rendered.push_str(part);
                }
            }
            segments.push(rendered);
        }
        segments.join(".")
    }
}

/// Split like Java's `String.split` with a literal separator: trailing empty
/// substrings are removed, and a string without the separator is returned whole.
fn java_split(input: &str, separator: char) -> Vec<&str> {
    let mut parts: Vec<&str> = input.split(separator).collect();
    if parts.len() > 1 {
        while parts.last() == Some(&"") {
            parts.pop();
        }
    }
    parts
}

/// `canonical` rendered in `format`, as a `&'static str` so attribute keys stay
/// as cheap to record as string literals.
///
/// Each rendering is computed once per process and format (see
/// [`MetricNames::for_format`]), so the leaked memory is bounded by the number
/// of names times the number of formats.
fn render(format: MetricNamingFormat, canonical: &'static str) -> &'static str {
    match format {
        MetricNamingFormat::Snake => canonical,
        _ => Box::leak(format.transform(canonical).into_boxed_str()),
    }
}

/// Declares [`MetricNames`] with one field per name constant.
macro_rules! metric_names {
    ($($field:ident: $canonical:ident,)*) => {
        /// Every metric name and attribute key of the client, rendered in one
        /// [`MetricNamingFormat`].
        pub(crate) struct MetricNames {
            $(pub(crate) $field: &'static str,)*
        }

        impl MetricNames {
            fn render(format: MetricNamingFormat) -> Self {
                Self {
                    $($field: render(format, $canonical),)*
                }
            }
        }

        /// Every name constant, in declaration order.
        #[cfg(test)]
        pub(crate) const ALL_CANONICAL_NAMES: &[&str] = &[$($canonical,)*];
    };
}

metric_names! {
    call_count: METRIC_CALL_COUNT,
    call_time: METRIC_CALL_TIME,
    request_key_count: METRIC_REQUEST_KEY_COUNT,
    response_key_count: METRIC_RESPONSE_KEY_COUNT,
    route_call_count: METRIC_ROUTE_CALL_COUNT,
    route_call_time: METRIC_ROUTE_CALL_TIME,
    route_pending_count: METRIC_ROUTE_PENDING_COUNT,
    route_rejection_ratio: METRIC_ROUTE_REJECTION_RATIO,
    request_rejection_count: METRIC_REQUEST_REJECTION_COUNT,
    request_rejection_ratio: METRIC_REQUEST_REJECTION_RATIO,
    version_update_failure_count: METRIC_VERSION_UPDATE_FAILURE_COUNT,
    version_current: METRIC_VERSION_CURRENT,
    metadata_staleness: METRIC_METADATA_STALENESS,
    request_fanout_count: METRIC_REQUEST_FANOUT_COUNT,
    instance_error_count: METRIC_INSTANCE_ERROR_COUNT,
    request_serialization_time: METRIC_REQUEST_SERIALIZATION_TIME,
    retry_call_count: METRIC_RETRY_CALL_COUNT,
    retry_request_key_count: METRIC_RETRY_REQUEST_KEY_COUNT,
    retry_response_key_count: METRIC_RETRY_RESPONSE_KEY_COUNT,
    retry_request_win_count: METRIC_RETRY_REQUEST_WIN_COUNT,
    call_submission_to_handling_time: METRIC_CALL_SUBMISSION_TO_HANDLING_TIME,
    transport_time: METRIC_TRANSPORT_TIME,
    response_decompression_time: METRIC_RESPONSE_DECOMPRESSION_TIME,
    response_deserialization_time: METRIC_RESPONSE_DESERIALIZATION_TIME,
    response_batch_stream_progress_time: METRIC_RESPONSE_BATCH_STREAM_PROGRESS_TIME,
    helix_group_count: METRIC_HELIX_GROUP_COUNT,
    helix_group_call_count: METRIC_HELIX_GROUP_CALL_COUNT,
    helix_group_call_time: METRIC_HELIX_GROUP_CALL_TIME,
    retry_rate_limit_target_tokens: METRIC_RETRY_RATE_LIMIT_TARGET_TOKENS,
    retry_rate_limit_remaining_tokens: METRIC_RETRY_RATE_LIMIT_REMAINING_TOKENS,
    retry_rate_limit_rejection_count: METRIC_RETRY_RATE_LIMIT_REJECTION_COUNT,
    dim_store_name: DIM_STORE_NAME,
    dim_request_method: DIM_REQUEST_METHOD,
    dim_response_status_category: DIM_RESPONSE_STATUS_CATEGORY,
    dim_http_status_code: DIM_HTTP_STATUS_CODE,
    dim_http_status_code_category: DIM_HTTP_STATUS_CODE_CATEGORY,
    dim_cluster_name: DIM_CLUSTER_NAME,
    dim_route_name: DIM_ROUTE_NAME,
    dim_rejection_reason: DIM_REJECTION_REASON,
    dim_instance_error_type: DIM_INSTANCE_ERROR_TYPE,
    dim_fanout_type: DIM_FANOUT_TYPE,
    dim_retry_type: DIM_RETRY_TYPE,
    dim_stream_progress: DIM_STREAM_PROGRESS,
    dim_helix_group_id: DIM_HELIX_GROUP_ID,
    dim_request_key_count_bucket: DIM_REQUEST_KEY_COUNT_BUCKET,
}

impl MetricNames {
    /// The names rendered in `format`, computed on first use.
    pub(crate) fn for_format(format: MetricNamingFormat) -> &'static MetricNames {
        static SNAKE: OnceLock<MetricNames> = OnceLock::new();
        static CAMEL: OnceLock<MetricNames> = OnceLock::new();
        static PASCAL: OnceLock<MetricNames> = OnceLock::new();
        let cell = match format {
            MetricNamingFormat::Snake => &SNAKE,
            MetricNamingFormat::Camel => &CAMEL,
            MetricNamingFormat::Pascal => &PASCAL,
        };
        cell.get_or_init(|| MetricNames::render(format))
    }
}

/// Creates the configured scope's meter while retaining its provider for the client.
pub(crate) type MeterFactory = Arc<dyn Fn(Cow<'static, str>) -> Meter + Send + Sync>;

/// Where a client's metrics go: the naming format of its instruments and
/// attribute keys, and the meter (instrumentation scope) it records into.
pub(crate) struct MetricsSettings {
    format: MetricNamingFormat,
    meter_name: Cow<'static, str>,
    meter_factory: Option<MeterFactory>,
}

impl MetricsSettings {
    pub(crate) fn new(
        format: MetricNamingFormat,
        meter_name: impl Into<Cow<'static, str>>,
        meter_factory: Option<MeterFactory>,
    ) -> Self {
        Self {
            format,
            meter_name: meter_name.into(),
            meter_factory,
        }
    }

    /// The metric names and attribute keys in this format.
    pub(crate) fn names(&self) -> &'static MetricNames {
        MetricNames::for_format(self.format)
    }

    /// This client's meter, from its own provider if set, or from the global provider.
    pub(crate) fn meter(&self) -> Meter {
        match &self.meter_factory {
            Some(factory) => factory(self.meter_name.clone()),
            None => self.meter_from(&global::meter_provider()),
        }
    }

    /// This client's meter from `provider`.
    pub(crate) fn meter_from(&self, provider: &impl MeterProvider) -> Meter {
        provider.meter(self.meter_name.clone())
    }
}

impl Default for MetricsSettings {
    fn default() -> Self {
        Self::new(MetricNamingFormat::Snake, DEFAULT_METER_NAME, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The examples in the Java format's own documentation.
    #[test]
    fn test_transform_matches_java_examples() {
        let name = "http.response.status_code";
        assert_eq!(MetricNamingFormat::Snake.transform(name), name);
        assert_eq!(
            MetricNamingFormat::Camel.transform(name),
            "http.response.statusCode"
        );
        assert_eq!(
            MetricNamingFormat::Pascal.transform(name),
            "Http.Response.StatusCode"
        );
    }

    #[test]
    fn test_transform_metric_names() {
        let name = "venice.fast_client.retry.request.win_count";
        assert_eq!(
            MetricNamingFormat::Pascal.transform(name),
            "Venice.FastClient.Retry.Request.WinCount"
        );
        assert_eq!(
            MetricNamingFormat::Camel.transform(name),
            "venice.fastClient.retry.request.winCount"
        );
        assert_eq!(
            MetricNamingFormat::Pascal.transform("venice.helix_group.id"),
            "Venice.HelixGroup.Id"
        );
    }

    /// Edge cases follow Java's `String.split`: empty segments and parts at
    /// the end are dropped, those in the middle and at the start are kept.
    /// Expected values are what the Java transformation returns for the same
    /// input.
    #[test]
    fn test_transform_follows_java_split_semantics() {
        let pascal = MetricNamingFormat::Pascal;
        let camel = MetricNamingFormat::Camel;
        assert_eq!(pascal.transform(""), "");
        assert_eq!(pascal.transform("."), "");
        assert_eq!(pascal.transform("a.b."), "A.B");
        assert_eq!(pascal.transform("a..b"), "A..B");
        assert_eq!(pascal.transform(".a"), ".A");
        assert_eq!(pascal.transform("a_"), "A");
        assert_eq!(pascal.transform("a__b"), "AB");
        assert_eq!(camel.transform("a__b"), "aB");
        assert_eq!(pascal.transform("_a"), "A");
        assert_eq!(camel.transform("_a"), "A");
        assert_eq!(pascal.transform("a.__"), "A.");
        assert_eq!(pascal.transform("v2.x2_y"), "V2.X2Y");
    }

    /// Java validates `snake_case` names before using them unchanged:
    /// non-empty, no spaces, only `[a-z0-9_.]`. The client's names must pass,
    /// so a Java and a Rust client configured with the default format agree.
    #[test]
    fn test_canonical_names_satisfy_java_snake_case_validation() {
        assert_eq!(ALL_CANONICAL_NAMES.len(), 45);
        for name in ALL_CANONICAL_NAMES {
            assert!(!name.is_empty());
            assert!(
                name.bytes().all(|b| b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || b == b'_'
                    || b == b'.'),
                "{name} is not a valid snake_case metric name"
            );
        }
        let unique: std::collections::HashSet<_> = ALL_CANONICAL_NAMES.iter().collect();
        assert_eq!(unique.len(), ALL_CANONICAL_NAMES.len(), "duplicate name");
    }

    #[test]
    fn test_default_settings() {
        let settings = MetricsSettings::default();
        assert_eq!(settings.format, MetricNamingFormat::Snake);
        assert_eq!(settings.meter_name, DEFAULT_METER_NAME);
        assert_eq!(DEFAULT_METER_NAME, "venice.fast_client");
        assert_eq!(MetricNamingFormat::default(), MetricNamingFormat::Snake);
    }
}

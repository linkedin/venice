//! Cluster-level OpenTelemetry metrics for Venice Fast Client.
//!
//! These metrics are the Rust equivalent of Java's `ClusterStats`, recorded
//! for cluster-wide events (version updates, metadata refresh) rather than
//! per user-facing request.
//!
//! Names are listed in the default `snake_case` format; see
//! [`MetricNamingFormat`](super::MetricNamingFormat).
//!
//! | Metric name | Type | Dimensions |
//! |-------------|------|------------|
//! | `venice.fast_client.store.version.update_failure_count` | Counter | `venice.store.name` |
//! | `venice.fast_client.store.version.current` | ObservableGauge | `venice.store.name` |
//! | `venice.fast_client.metadata.staleness_duration` | ObservableGauge (ms) | `venice.store.name`, `venice.cluster.name` |
//! | `venice.fast_client.instance.error_count` | Histogram | `venice.store.name`, `venice.instance.error_type` |
//!
//! **Java reference**: `com.linkedin.venice.fastclient.stats.ClusterStats`

use super::*;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use tokio::time::Instant;

/// Inner storage for cluster-level OTel instruments.
struct ClusterMetricsInner {
    version_update_failure_count: Counter<u64>,
    /// Handles for the ObservableGauge callbacks. Must be kept alive to prevent
    /// the OTel SDK from deregistering the callbacks.
    _version_current: opentelemetry::metrics::ObservableGauge<i64>,
    _metadata_staleness: opentelemetry::metrics::ObservableGauge<i64>,
    instance_error_count: Histogram<u64>,
}

/// Cluster-level metrics for a Venice Fast Client instance.
///
/// One `ClusterMetrics` is created per `RequestBasedMetadata` and records
/// version update failures, current version, and metadata staleness.
///
/// **Java equivalent**: `com.linkedin.venice.fastclient.stats.ClusterStats`
/// (stored as `clusterStats` on `RequestBasedMetadata`, `RequestBasedMetadata.java` line 136)
#[derive(Clone)]
pub(crate) struct ClusterMetrics {
    inner: Arc<ClusterMetricsInner>,
    store_name: Arc<str>,
    /// Metric names and attribute keys in the configured format.
    names: &'static MetricNames,
    /// Milliseconds from `origin` to the last successful metadata refresh, or `-1` if none has
    /// succeeded yet. Shared with the `ObservableGauge` callback for `Metadata.StalenessDuration`.
    ///
    /// **Java equivalent**: `FastClientStats.cacheTimeStampInMs`
    last_refresh_ms: Arc<AtomicI64>,

    /// The version the store serves, or `-1` before the first version switch. Shared with the
    /// `ObservableGauge` callback for `Store.Version.Current`.
    ///
    /// **Java equivalent**: `ClusterStats.currentVersion`, an `AtomicLong(-1)`
    current_version: Arc<AtomicI64>,

    /// The cluster the staleness gauge reports, kept for tests to read.
    #[cfg(test)]
    cluster: ClusterNameDimension,

    /// How many times the instance error counts were recorded, kept for tests to read.
    #[cfg(test)]
    instance_error_records: Arc<std::sync::atomic::AtomicUsize>,

    /// Monotonic origin for `last_refresh_ms`. Staleness is a local elapsed time — written on
    /// refresh, read on scrape — so it never leaves this process.
    origin: Instant,
}

impl ClusterMetrics {
    /// Create a new `ClusterMetrics` for the given store with the default
    /// [`MetricsSettings`], recording into the global meter provider.
    #[cfg(test)]
    pub fn new(store_name: &str) -> Self {
        Self::with_settings(
            store_name,
            ClusterNameDimension::unknown(),
            &MetricsSettings::default(),
        )
    }

    /// Create a new `ClusterMetrics` for the given store in `cluster`, recording into the
    /// global meter provider's meter and naming format from `settings`.
    pub fn with_settings(
        store_name: &str,
        cluster: ClusterNameDimension,
        settings: &MetricsSettings,
    ) -> Self {
        Self::with_meter_and_names(store_name, cluster, settings.meter(), settings.names())
    }

    /// Create a `ClusterMetrics` for the store in `cluster`, recording into `meter` under `names`.
    pub fn with_meter_and_names(
        store_name: &str,
        cluster: ClusterNameDimension,
        meter: opentelemetry::metrics::Meter,
        names: &'static MetricNames,
    ) -> Self {
        let last_refresh_ms = Arc::new(AtomicI64::new(-1));
        let current_version = Arc::new(AtomicI64::new(-1));
        let origin = Instant::now();

        // **Java**: `ClusterStats` registers `STORE_VERSION_CURRENT` as an `ASYNC_GAUGE` reading
        // `currentVersion`, so every collection reports the version the store serves, -1 before
        // the first one. A synchronous gauge would report a version once, in the collection after
        // the switch, and nothing until the next switch.
        let version_for_gauge = Arc::clone(&current_version);
        let version_attrs = [KeyValue::new(names.dim_store_name, store_name.to_string())];
        let version_current = meter
            .i64_observable_gauge(names.version_current)
            .with_unit(UNIT_NUMBER)
            .with_description("Current store version served by the client")
            .with_callback(move |observer| {
                observer.observe(version_for_gauge.load(Ordering::Acquire), &version_attrs);
            })
            .init();

        // Register ObservableGauge for metadata staleness.
        // The callback computes `now - cache_timestamp_ms` on each OTel scrape,
        // matching Java's AsyncGauge in FastClientStats (lines 316-329).
        // The handle must be stored to keep the callback alive.
        let cache_ts = Arc::clone(&last_refresh_ms);
        let staleness_store_name = store_name.to_string();
        let staleness_store_name_key = names.dim_store_name;
        let staleness_cluster_key = names.dim_cluster_name;
        #[cfg(test)]
        let cluster_for_test = cluster.clone();
        let metadata_staleness = meter
            .i64_observable_gauge(names.metadata_staleness)
            .with_unit(UNIT_MILLISECOND)
            .with_description("High watermark of metadata staleness in ms")
            .with_callback(move |observer| {
                // **Java**: FastClientStats re-registers this gauge with the new cluster in its
                // base dimensions whenever the cluster changes; reading it here is the same.
                let attrs = [
                    KeyValue::new(staleness_store_name_key, staleness_store_name.clone()),
                    KeyValue::new(staleness_cluster_key, cluster.value()),
                ];
                let last = cache_ts.load(Ordering::Acquire);
                // Java: returns 0 for OTel when no successful refresh yet
                let staleness_ms = if last < 0 {
                    0
                } else {
                    origin.elapsed().as_millis() as i64 - last
                };
                observer.observe(staleness_ms, &attrs);
            })
            .init();

        Self {
            inner: Arc::new(ClusterMetricsInner {
                version_update_failure_count: meter
                    .u64_counter(names.version_update_failure_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Count of version update failures for the store")
                    .init(),
                _version_current: version_current,
                _metadata_staleness: metadata_staleness,
                instance_error_count: meter
                    .u64_histogram(names.instance_error_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Count of instance errors for the store")
                    .init(),
            }),
            store_name: Arc::from(store_name),
            names,
            last_refresh_ms,
            current_version,
            origin,
            #[cfg(test)]
            cluster: cluster_for_test,
            #[cfg(test)]
            instance_error_records: Arc::default(),
        }
    }

    /// The cluster the staleness gauge reports now.
    #[cfg(test)]
    pub(crate) fn cluster_for_test(&self) -> String {
        self.cluster.value()
    }

    /// How many times [`record_instance_error_counts`](Self::record_instance_error_counts) ran.
    #[cfg(test)]
    pub(crate) fn instance_error_records_for_test(&self) -> usize {
        self.instance_error_records.load(Ordering::Relaxed)
    }

    /// Record a version update failure.
    ///
    /// **Java equivalent**: `ClusterStats.recordVersionUpdateFailure()` (line 144),
    /// called from `RequestBasedMetadata.updateCache()` (line 723) when metadata
    /// fetch fails twice (initial failure + on-demand retry failure).
    pub fn record_version_update_failure(&self) {
        let attrs = [KeyValue::new(
            self.names.dim_store_name,
            self.store_name.to_string(),
        )];
        self.inner.version_update_failure_count.add(1, &attrs);
    }

    /// Update the version the current store version gauge reports.
    ///
    /// **Java equivalent**: `ClusterStats.updateCurrentVersion(int)`, called from
    /// `RequestBasedMetadata.updateCache()` after a successful version switch. As in Java, it
    /// only sets the value; the gauge reads it at every collection.
    pub fn record_current_version(&self, version: i32) {
        self.current_version
            .store(i64::from(version), Ordering::Release);
    }

    /// Update the metadata cache timestamp to `refresh_started`, when the refresh that just
    /// succeeded began.
    ///
    /// **Java equivalent**: `FastClientStats.updateCacheTimestamp(long)` (line 367), called from
    /// `RequestBasedMetadata.updateCache()` (line 691) after all metadata updates succeed, with
    /// the time it read when the refresh began (line 500). The `ObservableGauge` callback
    /// registered in `new()` computes `now - cache_timestamp_ms` on each OTel scrape, matching
    /// Java's `AsyncGauge`.
    pub fn update_cache_timestamp(&self, refresh_started: Instant) {
        let since_origin = refresh_started.saturating_duration_since(self.origin);
        self.last_refresh_ms
            .store(since_origin.as_millis() as i64, Ordering::Release);
    }

    /// What the staleness gauge would report now.
    #[cfg(test)]
    pub(crate) fn staleness_ms_for_test(&self) -> i64 {
        let last = self.last_refresh_ms.load(Ordering::Acquire);
        if last < 0 {
            0
        } else {
            self.origin.elapsed().as_millis() as i64 - last
        }
    }

    /// Record instance error counts (blocked, unhealthy, overloaded).
    ///
    /// **Java equivalent**: `ClusterStats.recordBlockedInstanceCount()` (line 128),
    /// `recordUnhealthyInstanceCount()` (line 132), `recordOverloadedInstanceCount()`
    /// (line 136), called from `StatsAvroGenericStoreClient.recordPerRouteMetrics()`
    /// (lines 253-255) once per request before the per-route iteration.
    pub fn record_instance_error_counts(
        &self,
        blocked_count: u32,
        unhealthy_count: u32,
        overloaded_count: u32,
    ) {
        #[cfg(test)]
        self.instance_error_records.fetch_add(1, Ordering::Relaxed);
        let store_name = self.store_name.to_string();
        self.inner.instance_error_count.record(
            blocked_count as u64,
            &[
                KeyValue::new(self.names.dim_store_name, store_name.clone()),
                KeyValue::new(self.names.dim_instance_error_type, "blocked"),
            ],
        );
        self.inner.instance_error_count.record(
            unhealthy_count as u64,
            &[
                KeyValue::new(self.names.dim_store_name, store_name.clone()),
                KeyValue::new(self.names.dim_instance_error_type, "unhealthy"),
            ],
        );
        self.inner.instance_error_count.record(
            overloaded_count as u64,
            &[
                KeyValue::new(self.names.dim_store_name, store_name),
                KeyValue::new(self.names.dim_instance_error_type, "overloaded"),
            ],
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cluster_metrics_creation() {
        let metrics = ClusterMetrics::new("test_store");
        assert_eq!(&*metrics.store_name, "test_store");
    }

    #[test]
    fn test_record_version_update_failure() {
        let metrics = ClusterMetrics::new("test_store");
        metrics.record_version_update_failure();
        metrics.record_version_update_failure();
    }

    /// `store.version.current` is observed at every collection, as Java's `ASYNC_GAUGE` over
    /// `ClusterStats.currentVersion` is, and reads -1 until the first version. A gauge that is only
    /// written on a version switch would be exported once after the switch and be absent for the
    /// hours or days until the next one.
    #[test]
    fn test_current_version_is_reported_at_every_collection() {
        use opentelemetry::metrics::MeterProvider;
        let (reader, provider) = crate::metrics::test_metrics::setup_test_metrics();
        let metrics = ClusterMetrics::with_meter_and_names(
            "version_store",
            ClusterNameDimension::unknown(),
            provider.meter(DEFAULT_METER_NAME),
            MetricsSettings::default().names(),
        );
        let reported =
            || crate::metrics::test_metrics::get_i64_gauge_values(&reader, METRIC_VERSION_CURRENT);

        assert_eq!(reported(), vec![-1], "before the first version");
        metrics.record_current_version(5);
        assert_eq!(reported(), vec![5]);
        assert_eq!(reported(), vec![5], "a collection with no new version");
    }

    #[test]
    fn test_record_instance_error_counts() {
        let metrics = ClusterMetrics::new("test_store");
        metrics.record_instance_error_counts(2, 1, 0);
    }

    #[test]
    fn test_record_instance_error_counts_all_zero() {
        let metrics = ClusterMetrics::new("test_store");
        metrics.record_instance_error_counts(0, 0, 0);
    }

    /// Staleness is a local elapsed time measured from a monotonic origin, not a wall-clock
    /// epoch. Asserting only `>= 0` would pass for either, since epoch millis are also positive —
    /// so bound it, which is what distinguishes an elapsed duration from `SystemTime::now()`.
    #[test]
    fn test_update_cache_timestamp_records_refresh() {
        let metrics = ClusterMetrics::new("test_store");
        assert_eq!(
            metrics.last_refresh_ms.load(Ordering::Acquire),
            -1,
            "no successful refresh has occurred yet"
        );
        metrics.update_cache_timestamp(Instant::now());
        let elapsed = metrics.last_refresh_ms.load(Ordering::Acquire);
        assert!(
            (0..60_000).contains(&elapsed),
            "expected a short elapsed time since the metrics origin, got {elapsed}ms -- a value \
             this large means a wall-clock epoch is being stored instead"
        );
    }
}

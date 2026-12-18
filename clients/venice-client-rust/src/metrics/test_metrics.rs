//! In-memory metric collection for tests.
//!
//! Wraps an OpenTelemetry SDK [`ManualReader`] so a test can build its own
//! meter provider, record through it, and read the values back synchronously.

use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::data::{
    Gauge, Histogram as HistogramData, ResourceMetrics, ScopeMetrics, Sum, Temporality,
};
use opentelemetry_sdk::metrics::reader::{AggregationSelector, MetricReader, TemporalitySelector};
use opentelemetry_sdk::metrics::{
    Aggregation, InstrumentKind, ManualReader, Pipeline, SdkMeterProvider,
};
use std::sync::{Arc, Weak};

/// A cloneable handle to a [`ManualReader`]: one clone goes into the meter
/// provider, the test keeps the other to collect from.
#[derive(Clone, Debug)]
pub(crate) struct TestMetricReader(Arc<ManualReader>);

impl TestMetricReader {
    fn new() -> Self {
        Self(Arc::new(ManualReader::builder().build()))
    }
}

impl TemporalitySelector for TestMetricReader {
    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.0.temporality(kind)
    }
}

impl AggregationSelector for TestMetricReader {
    fn aggregation(&self, kind: InstrumentKind) -> Aggregation {
        self.0.aggregation(kind)
    }
}

impl MetricReader for TestMetricReader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.0.register_pipeline(pipeline)
    }

    fn collect(&self, rm: &mut ResourceMetrics) -> opentelemetry::metrics::Result<()> {
        self.0.collect(rm)
    }

    fn shutdown(&self) -> opentelemetry::metrics::Result<()> {
        self.0.shutdown()
    }

    fn force_flush(&self) -> opentelemetry::metrics::Result<()> {
        self.0.force_flush()
    }
}

/// A meter provider whose metrics the returned reader collects.
pub(crate) fn setup_test_metrics() -> (TestMetricReader, SdkMeterProvider) {
    let reader = TestMetricReader::new();
    let meter_provider = SdkMeterProvider::builder()
        .with_reader(reader.clone())
        .build();
    (reader, meter_provider)
}

fn collect_metrics(reader: &TestMetricReader) -> Vec<ScopeMetrics> {
    let mut metrics = ResourceMetrics {
        resource: Resource::empty(),
        scope_metrics: Vec::new(),
    };
    reader.collect(&mut metrics).unwrap();
    metrics.scope_metrics
}

fn has_dimension(
    attributes: &[opentelemetry::KeyValue],
    dimension_key: &str,
    dimension_value: &str,
) -> bool {
    attributes
        .iter()
        .any(|kv| kv.key.as_str() == dimension_key && kv.value.to_string() == dimension_value)
}

/// Sum of a `u64` counter's data points carrying `dimension_key=dimension_value`.
pub(crate) fn get_counter_value_with_dimension(
    reader: &TestMetricReader,
    metric_name: &str,
    dimension_key: &str,
    dimension_value: &str,
) -> u64 {
    collect_metrics(reader)
        .iter()
        .flat_map(|sm| sm.metrics.iter())
        .filter(|m| m.name == metric_name)
        .filter_map(|m| m.data.as_any().downcast_ref::<Sum<u64>>())
        .flat_map(|data| data.data_points.iter())
        .filter(|dp| has_dimension(&dp.attributes, dimension_key, dimension_value))
        .map(|dp| dp.value)
        .sum()
}

/// Number of samples an `f64` histogram recorded with `dimension_key=dimension_value`.
pub(crate) fn get_histogram_count_with_dimension(
    reader: &TestMetricReader,
    metric_name: &str,
    dimension_key: &str,
    dimension_value: &str,
) -> u64 {
    collect_metrics(reader)
        .iter()
        .flat_map(|sm| sm.metrics.iter())
        .filter(|m| m.name == metric_name)
        .filter_map(|m| m.data.as_any().downcast_ref::<HistogramData<f64>>())
        .flat_map(|data| data.data_points.iter())
        .filter(|dp| has_dimension(&dp.attributes, dimension_key, dimension_value))
        .map(|dp| dp.count)
        .sum()
}

/// Sum of the samples an `f64` histogram recorded with `dimension_key=dimension_value`.
pub(crate) fn get_histogram_sum_with_dimension(
    reader: &TestMetricReader,
    metric_name: &str,
    dimension_key: &str,
    dimension_value: &str,
) -> f64 {
    collect_metrics(reader)
        .iter()
        .flat_map(|sm| sm.metrics.iter())
        .filter(|m| m.name == metric_name)
        .filter_map(|m| m.data.as_any().downcast_ref::<HistogramData<f64>>())
        .flat_map(|data| data.data_points.iter())
        .filter(|dp| has_dimension(&dp.attributes, dimension_key, dimension_value))
        .map(|dp| dp.sum)
        .sum()
}

/// Count and sum of the samples a `u64` histogram recorded with `dimension_key=dimension_value`.
pub(crate) fn get_u64_histogram_with_dimension(
    reader: &TestMetricReader,
    metric_name: &str,
    dimension_key: &str,
    dimension_value: &str,
) -> (u64, u64) {
    collect_metrics(reader)
        .iter()
        .flat_map(|sm| sm.metrics.iter())
        .filter(|m| m.name == metric_name)
        .filter_map(|m| m.data.as_any().downcast_ref::<HistogramData<u64>>())
        .flat_map(|data| data.data_points.iter())
        .filter(|dp| has_dimension(&dp.attributes, dimension_key, dimension_value))
        .fold((0, 0), |(count, sum), dp| (count + dp.count, sum + dp.sum))
}

/// The values an `i64` gauge reports in one collection, in data point order.
pub(crate) fn get_i64_gauge_values(reader: &TestMetricReader, metric_name: &str) -> Vec<i64> {
    collect_metrics(reader)
        .iter()
        .flat_map(|sm| sm.metrics.iter())
        .filter(|m| m.name == metric_name)
        .filter_map(|m| m.data.as_any().downcast_ref::<Gauge<i64>>())
        .flat_map(|data| data.data_points.iter())
        .map(|dp| dp.value)
        .collect()
}

/// The meter (instrumentation scope) name, metric name and unit of every metric the reader
/// collects.
pub(crate) fn metric_scopes_and_units(reader: &TestMetricReader) -> Vec<(String, String, String)> {
    collect_metrics(reader)
        .iter()
        .flat_map(|sm| {
            sm.metrics.iter().map(move |m| {
                (
                    sm.scope.name.to_string(),
                    m.name.to_string(),
                    m.unit.to_string(),
                )
            })
        })
        .collect()
}

/// The name and attributes of every data point the reader collects, whatever the instrument.
pub(crate) fn data_point_attributes(
    reader: &TestMetricReader,
) -> Vec<(String, Vec<opentelemetry::KeyValue>)> {
    let mut points = Vec::new();
    for scope in collect_metrics(reader) {
        for metric in &scope.metrics {
            let data = metric.data.as_any();
            macro_rules! collect {
                ($($kind:ty),*) => {$(
                    if let Some(series) = data.downcast_ref::<$kind>() {
                        for point in &series.data_points {
                            points.push((metric.name.to_string(), point.attributes.clone()));
                        }
                    }
                )*};
            }
            collect!(
                Sum<u64>,
                Sum<i64>,
                Sum<f64>,
                HistogramData<u64>,
                HistogramData<f64>,
                Gauge<u64>,
                Gauge<i64>,
                Gauge<f64>
            );
        }
    }
    points
}

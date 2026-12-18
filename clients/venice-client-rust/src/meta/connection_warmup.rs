//! Connection warmup for Venice Fast Client.
//!
//! Warms up connections to storage instances discovered from metadata updates,
//! over whichever HTTP version the client's HTTP client speaks.
//! Uses a `DashMap<String, WarmupEntry>` to track in-progress and completed warmup
//! futures, avoiding duplicate requests across periodic metadata refreshes.
//!
//! **Java method**: `RequestBasedMetadata.warmupConnectionToInstances()`
//! (RequestBasedMetadata.java lines 341-461)

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use std::time::Duration;

use dashmap::DashMap;
use log::{info, warn};
use tokio::task::JoinHandle;

use crate::error::VeniceResult;
use crate::transport::TransportClient;

/// Tracks a single replica's warmup state.
/// The `succeeded` flag is set by the spawned task on success, allowing the
/// reconciliation logic to distinguish finished+succeeded from finished+failed
/// (matching Java's `CompletableFuture.isCompletedExceptionally()`).
pub struct WarmupEntry {
    pub handle: JoinHandle<()>,
    pub succeeded: Arc<AtomicBool>,
}

/// Warm up connections to storage instances for a given store version.
///
/// **Java method**: `private void warmupConnectionToInstances(int currentFetchedVersion, int partitionCount)`
/// (RequestBasedMetadata.java lines 341-461)
///
/// For each partition in `[0, partition_count)`, collects all replicas via `get_replicas_fn`,
/// then calls [`TransportClient::warm_up`] on `transport_client` for each replica that hasn't
/// already been warmed up or that failed in a previous attempt. Java sends a health-check GET
/// (`{replica}/health`), which is what `warm_up` does by default.
///
/// The `warmup_futures` map tracks per-replica warmup state across calls so that:
/// - Replicas no longer in the latest metadata are cancelled.
/// - Replicas with an in-progress warmup from a prior refresh are not restarted.
/// - Replicas that succeeded previously are skipped.
/// - Replicas that failed previously are retried.
pub async fn warmup_connection_to_instances(
    store_name: &str,
    version: i32,
    partition_count: i32,
    warmup_futures: &Arc<DashMap<String, WarmupEntry>>,
    transport_client: &Arc<dyn TransportClient>,
    warmup_timeout: Duration,
    get_replicas_fn: &(dyn Fn(i32, i32) -> Vec<String> + Send + Sync),
) -> VeniceResult<()> {
    // Java lines 342-346: Collect all replicas across all partitions
    let mut new_replicas: HashSet<String> = HashSet::new();
    for partition_id in 0..partition_count {
        for replica in get_replicas_fn(version, partition_id) {
            new_replicas.insert(replica);
        }
    }

    // Java lines 347-349: Log prefix and instance count
    let log_prefix = format!(
        "Metadata connection warmup for store {} version {}:",
        store_name, version
    );
    info!(
        "{} Newly fetched metadata has {} instances",
        log_prefix,
        new_replicas.len()
    );

    // Java lines 351-380: Reconcile existing warmup futures with newly fetched replicas
    let mut in_progress_from_past: HashSet<String> = HashSet::new();
    let mut warmup_successful_in_past = 0u32;
    let mut to_remove: Vec<String> = Vec::new();

    for entry in warmup_futures.iter() {
        let replica = entry.key().clone();
        let warmup = entry.value();

        if !new_replicas.contains(&replica) {
            // Java lines 359-364: Replica no longer in metadata — cancel if still running
            if !warmup.handle.is_finished() {
                warmup.handle.abort();
            }
            to_remove.push(replica);
        } else if !warmup.handle.is_finished() {
            // Java lines 367-370: Still in progress from a past refresh; don't restart
            in_progress_from_past.insert(replica.clone());
            new_replicas.remove(&replica);
        } else if warmup.succeeded.load(Ordering::Relaxed) {
            // Java lines 371-374: Completed successfully — skip
            new_replicas.remove(&replica);
            warmup_successful_in_past += 1;
        } else {
            // Java lines 375-378: isCompletedExceptionally() — remove so it gets retried
            to_remove.push(replica);
        }
    }

    for key in to_remove {
        warmup_futures.remove(&key);
    }

    // Java lines 382-388
    if !in_progress_from_past.is_empty() {
        let instances_str: Vec<&str> = in_progress_from_past.iter().map(|s| s.as_str()).collect();
        warn!(
            "{} {} instances still incomplete from the previous attempt, not retrying again for these instances: {}",
            log_prefix,
            in_progress_from_past.len(),
            instances_str.join(",")
        );
    }

    // Java lines 390-397: Early return if no new replicas need warmup
    let instance_count = new_replicas.len();
    if instance_count == 0 {
        if in_progress_from_past.is_empty() {
            info!(
                "{} all instances are already warmed up in the previous attempts",
                log_prefix
            );
        }
        return Ok(());
    }

    // Java lines 399-407: Log warmup start
    if warmup_successful_in_past > 0 {
        info!(
            "{} {} instances already warmed up in the previous attempts, Starting connection warm up from fast client to the remaining {} instances",
            log_prefix, warmup_successful_in_past, instance_count
        );
    } else {
        info!(
            "{} Starting connection warm up from fast client to {} instances",
            log_prefix, instance_count
        );
    }

    // Java lines 409-429: warm the replicas in parallel
    let success_count = Arc::new(AtomicU32::new(0));
    let failure_count = Arc::new(AtomicU32::new(0));
    // Every task holds a sender until it ends, finished or aborted by a later refresh, so the
    // channel closes exactly when none of this call's warmup tasks is left. Nothing is sent.
    let (task_running, mut all_tasks_ended) = tokio::sync::mpsc::channel::<()>(1);

    for replica in &new_replicas {
        // Java lines 412-415 send `GET {replica}/health` through the R2 client; `warm_up` does
        // that and opens the connections the transport reads the replica with.
        let client = Arc::clone(transport_client);
        let log_prefix_clone = log_prefix.clone();
        let replica_clone = replica.clone();
        let success_counter = Arc::clone(&success_count);
        let failure_counter = Arc::clone(&failure_count);
        let running = task_running.clone();
        let succeeded = Arc::new(AtomicBool::new(false));
        let succeeded_clone = Arc::clone(&succeeded);

        let handle = tokio::spawn(async move {
            let _running = running;
            match tokio::time::timeout(warmup_timeout, client.warm_up(&replica_clone)).await {
                Ok(Ok(_)) => {
                    succeeded_clone.store(true, Ordering::Relaxed);
                    success_counter.fetch_add(1, Ordering::Relaxed);
                }
                Ok(Err(e)) => {
                    failure_counter.fetch_add(1, Ordering::Relaxed);
                    warn!(
                        "{} warmup failed for replica: {}: {}",
                        log_prefix_clone, replica_clone, e
                    );
                }
                Err(_) => {
                    failure_counter.fetch_add(1, Ordering::Relaxed);
                    warn!(
                        "{} warmup timed out for replica: {}",
                        log_prefix_clone, replica_clone
                    );
                }
            }
        });

        warmup_futures.insert(replica.clone(), WarmupEntry { handle, succeeded });
    }
    drop(task_running);

    // Java lines 431-434: CompletableFuture.allOf(...).get(timeout, SECONDS)
    // Entries stay in the map so concurrent refreshes see them as in-progress.
    let timed_out = tokio::time::timeout(warmup_timeout, all_tasks_ended.recv())
        .await
        .is_err();

    let success = success_count.load(Ordering::Relaxed);
    let failure = failure_count.load(Ordering::Relaxed);

    if !timed_out {
        // Java line 435: LOGGER.info("{} {} instances succeeded", ...)
        if failure == 0 {
            info!("{} {} instances warm-up succeeded", log_prefix, success);
        } else {
            let failed_list: Vec<String> = new_replicas
                .iter()
                .filter(|r| {
                    warmup_futures
                        .get(*r)
                        .is_some_and(|e| !e.value().succeeded.load(Ordering::Relaxed))
                })
                .cloned()
                .collect();
            warn!(
                "{} {} instances succeeded, {} instances failed. Failed instances {} will be retried during the periodic metadata refresh.",
                log_prefix,
                success,
                failure,
                failed_list.join(",")
            );
        }
    } else {
        // Java lines 439-459: Timeout and failure handling
        let not_completed = instance_count as u32 - (success + failure);
        let failed_list: Vec<String> = new_replicas
            .iter()
            .filter(|r| {
                warmup_futures.get(*r).is_some_and(|e| {
                    e.value().handle.is_finished() && !e.value().succeeded.load(Ordering::Relaxed)
                })
            })
            .cloned()
            .collect();
        warn!(
            "{} {} instances succeeded, {} instances failed and {} instances failed to finish within {} seconds. Failed instances {} will be retried during the periodic metadata refresh.",
            log_prefix,
            success,
            failure,
            not_completed,
            warmup_timeout.as_secs(),
            failed_list.join(",")
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::VeniceResult;
    use crate::transport::{TransportClient, TransportClientResponse};
    use async_trait::async_trait;

    /// Helper to create a finished, succeeded WarmupEntry for pre-populating the map.
    fn succeeded_entry() -> WarmupEntry {
        WarmupEntry {
            handle: tokio::spawn(async {}),
            succeeded: Arc::new(AtomicBool::new(true)),
        }
    }

    /// Helper to create a finished, failed WarmupEntry for pre-populating the map.
    fn failed_entry() -> WarmupEntry {
        WarmupEntry {
            handle: tokio::spawn(async {}),
            succeeded: Arc::new(AtomicBool::new(false)),
        }
    }

    struct MockWarmupTransportClient {
        call_count: AtomicU32,
    }

    impl MockWarmupTransportClient {
        fn new() -> Self {
            Self {
                call_count: AtomicU32::new(0),
            }
        }
    }

    #[async_trait]
    impl TransportClient for MockWarmupTransportClient {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            self.call_count.fetch_add(1, Ordering::Relaxed);
            Ok(TransportClientResponse {
                schema_id: -1,
                compression_strategy: crate::transport::CompressionStrategy::NoOp,
                body: vec![].into(),
            })
        }
    }

    struct FailingTransportClient;

    #[async_trait]
    impl TransportClient for FailingTransportClient {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            Err(crate::error::VeniceError::TransportError(anyhow::anyhow!(
                "connection refused"
            )))
        }
    }

    #[tokio::test]
    async fn test_warmup_basic() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let client: Arc<dyn TransportClient> = Arc::new(MockWarmupTransportClient::new());

        let replicas = vec![
            "https://host1:8080".to_string(),
            "https://host2:8080".to_string(),
        ];
        let replicas_clone = replicas.clone();

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            1,
            &warmup_futures,
            &client,
            Duration::from_secs(5),
            &|_version, _partition| replicas_clone.clone(),
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(warmup_futures.len(), 2);
        // Both should be marked as succeeded
        for entry in warmup_futures.iter() {
            assert!(entry.value().succeeded.load(Ordering::Relaxed));
        }
    }

    #[tokio::test]
    async fn test_warmup_no_replicas() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let client: Arc<dyn TransportClient> = Arc::new(MockWarmupTransportClient::new());

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            1,
            &warmup_futures,
            &client,
            Duration::from_secs(5),
            &|_version, _partition| vec![],
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(warmup_futures.len(), 0);
    }

    #[tokio::test]
    async fn test_warmup_already_warmed_up() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let client: Arc<dyn TransportClient> = Arc::new(MockWarmupTransportClient::new());

        warmup_futures.insert("https://host1:8080".to_string(), succeeded_entry());
        // Give the spawned task a moment to finish
        tokio::time::sleep(Duration::from_millis(10)).await;

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            1,
            &warmup_futures,
            &client,
            Duration::from_secs(5),
            &|_version, _partition| vec!["https://host1:8080".to_string()],
        )
        .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_warmup_retries_failed_replicas() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let mock = Arc::new(MockWarmupTransportClient::new());
        let client: Arc<dyn TransportClient> = Arc::clone(&mock) as Arc<dyn TransportClient>;

        // Pre-populate with a finished but *failed* entry
        warmup_futures.insert("https://host1:8080".to_string(), failed_entry());
        tokio::time::sleep(Duration::from_millis(10)).await;

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            1,
            &warmup_futures,
            &client,
            Duration::from_secs(5),
            &|_version, _partition| vec!["https://host1:8080".to_string()],
        )
        .await;

        assert!(result.is_ok());
        // Should have been retried — the mock received a health check call
        assert_eq!(mock.call_count.load(Ordering::Relaxed), 1);
        // And now marked as succeeded
        assert!(
            warmup_futures
                .get("https://host1:8080")
                .unwrap()
                .succeeded
                .load(Ordering::Relaxed)
        );
    }

    #[tokio::test]
    async fn test_warmup_removes_stale_replicas() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let client: Arc<dyn TransportClient> = Arc::new(MockWarmupTransportClient::new());

        warmup_futures.insert("https://stale-host:8080".to_string(), succeeded_entry());
        tokio::time::sleep(Duration::from_millis(10)).await;

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            1,
            &warmup_futures,
            &client,
            Duration::from_secs(5),
            &|_version, _partition| vec!["https://new-host:8080".to_string()],
        )
        .await;

        assert!(result.is_ok());
        assert!(!warmup_futures.contains_key("https://stale-host:8080"));
        assert!(warmup_futures.contains_key("https://new-host:8080"));
    }

    #[tokio::test]
    async fn test_warmup_with_failures() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let client: Arc<dyn TransportClient> = Arc::new(FailingTransportClient);

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            1,
            &warmup_futures,
            &client,
            Duration::from_secs(5),
            &|_version, _partition| vec!["https://host1:8080".to_string()],
        )
        .await;

        // Warmup failures don't cause the method to fail — they're best-effort
        assert!(result.is_ok());
        // Entry should exist but not be marked as succeeded
        assert!(
            !warmup_futures
                .get("https://host1:8080")
                .unwrap()
                .succeeded
                .load(Ordering::Relaxed)
        );
    }

    #[tokio::test]
    async fn test_warmup_multiple_partitions() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let mock = Arc::new(MockWarmupTransportClient::new());
        let client: Arc<dyn TransportClient> = Arc::clone(&mock) as Arc<dyn TransportClient>;

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            3, // 3 partitions
            &warmup_futures,
            &client,
            Duration::from_secs(5),
            &|_version, partition| vec![format!("https://host{}:8080", partition)],
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(warmup_futures.len(), 3);
        assert_eq!(mock.call_count.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn test_warmup_deduplicates_across_partitions() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let mock = Arc::new(MockWarmupTransportClient::new());
        let client: Arc<dyn TransportClient> = Arc::clone(&mock) as Arc<dyn TransportClient>;

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            3, // 3 partitions, but all share the same replica
            &warmup_futures,
            &client,
            Duration::from_secs(5),
            &|_version, _partition| vec!["https://shared-host:8080".to_string()],
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(warmup_futures.len(), 1);
        assert_eq!(mock.call_count.load(Ordering::Relaxed), 1);
    }

    struct SlowTransportClient;

    #[async_trait]
    impl TransportClient for SlowTransportClient {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            // Sleep longer than the test's warmup timeout (100ms) so
            // the timeout branch is exercised. The tokio runtime cancels
            // this task when the test function returns.
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(TransportClientResponse {
                schema_id: -1,
                compression_strategy: crate::transport::CompressionStrategy::NoOp,
                body: vec![].into(),
            })
        }
    }

    #[tokio::test]
    async fn test_warmup_timeout() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let client: Arc<dyn TransportClient> = Arc::new(SlowTransportClient);

        let result = warmup_connection_to_instances(
            "test_store",
            1,
            1,
            &warmup_futures,
            &client,
            Duration::from_millis(100), // very short timeout
            &|_version, _partition| vec!["https://slow-host:8080".to_string()],
        )
        .await;

        // Timeout is best-effort, should not error
        assert!(result.is_ok());
        // Entry should still be in the map (handle is in-progress, not succeeded)
        assert!(warmup_futures.contains_key("https://slow-host:8080"));
        let entry = warmup_futures.get("https://slow-host:8080").unwrap();
        assert!(!entry.succeeded.load(Ordering::Relaxed));
    }

    /// A refresh whose metadata no longer lists a replica aborts that replica's in-flight
    /// warmup task, and an aborted task never reports back. The waiter has to notice that the
    /// tasks ended instead of sitting out the warmup timeout.
    #[tokio::test(start_paused = true)]
    async fn test_warmup_returns_when_its_tasks_are_aborted() {
        let warmup_futures: Arc<DashMap<String, WarmupEntry>> = Arc::new(DashMap::new());
        let client: Arc<dyn TransportClient> = Arc::new(SlowTransportClient);

        let registered = Arc::clone(&warmup_futures);
        let refresh = tokio::spawn(async move {
            while registered.len() < 2 {
                tokio::task::yield_now().await;
            }
            for entry in registered.iter() {
                entry.value().handle.abort();
            }
        });

        let started = tokio::time::Instant::now();
        warmup_connection_to_instances(
            "test_store",
            1,
            1,
            &warmup_futures,
            &client,
            Duration::from_secs(20),
            &|_version, _partition| {
                vec![
                    "https://host-a:8080".to_string(),
                    "https://host-b:8080".to_string(),
                ]
            },
        )
        .await
        .unwrap();
        refresh.await.unwrap();

        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the warmup waited out its timeout after its tasks were aborted"
        );
    }
}

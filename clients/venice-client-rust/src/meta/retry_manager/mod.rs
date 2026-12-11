//! Token-bucket-based retry rate limiter.
//!
//! - [`RetryManager`]: dynamically adjusts a retry budget based on observed request QPS.
//! - [`RetryManagerStats`]: OTel metrics for the retry manager.
//!
//! **Java equivalent**: `com.linkedin.venice.meta.RetryManager`
//!                       + `com.linkedin.venice.stats.RetryManagerStats`

mod manager;
mod retry_manager_stats;

#[allow(unused_imports)]
pub(crate) use manager::{RequestRetryType, RetryManager, SharedTokenBucket};
#[allow(unused_imports)]
pub(crate) use retry_manager_stats::RetryManagerStats;

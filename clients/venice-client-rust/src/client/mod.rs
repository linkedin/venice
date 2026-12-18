//! Client module - Client implementations for Venice Fast Client
//!
//! This module provides the main client implementations for reading from Venice stores.
//!
//! # Main Components
//!
//! - [`AvroFastClient`]: High-level client returning Avro values, with long-tail retry
//! - [`ComputeRequestBuilder`]: Read compute requests, from [`AvroFastClient::compute`]
//! - [`AvroGenericStoreClient`]: Main client for Avro generic record operations
//! - [`GetRequestContext`]: Request context for single-key GET operations
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.fastclient` package

mod avro_fast_client;
mod compute_request;
pub(crate) mod compute_result;
mod internal;
pub mod request_context;
#[allow(dead_code)]
pub mod retriable_client;
pub mod types;

pub use avro_fast_client::AvroFastClient;
pub use compute_request::{ComputeRequestBuilder, PreparedComputeRequest};
#[doc(hidden)]
pub use compute_result::COMPUTATION_ERROR_MAP_FIELD;
pub use compute_result::{ComputeResult, ComputeValue};
pub use internal::{AvroGenericStoreClient, EntityResponse, VeniceResponseMap};
pub use request_context::{
    BatchGetRequestContext, ComputeRequestContext, GetRequestContext, KeyInfo,
    MultiKeyRequestContext, RequestContext, RequestType, RetryContext,
};
pub use retriable_client::RetriableAvroGenericStoreClient;
pub use types::{
    KeySerializer, KeyTranscoder, ResponseMap, StreamingHandle, StreamingReceiver,
    StreamingResultItem, VeniceKey, VeniceKeyBound,
};

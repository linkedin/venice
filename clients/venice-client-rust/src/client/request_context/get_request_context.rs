//! Request context for single-key GET operations.
//!
//! **Java reference**: `com.linkedin.venice.fastclient.GetRequestContext`

use super::{RequestContext, RequestType, RetryContext};

/// Request context for single-key GET operations.
///
/// Extends [`RequestContext`] with additional fields specific to single-key GET requests.
///
/// Maps to `com.linkedin.venice.fastclient.GetRequestContext<K>` in Java.
///
/// # Type Parameters
///
/// * `K` - Type of the key
///
/// # Fields
///
/// - `base`: Base request context with common fields
/// - `partition_id`: Partition ID for this key (-1 if not set)
/// - `request_uri`: Request URI to the backend server
/// - `retry_context`: Retry context if retry is needed
/// - `serialized_key`: Serialized key bytes
/// - `route`: Route/replica URL for this request
/// - `key`: Original key object
///
/// # Example
///
/// ```
/// use venice_client::client::request_context::{GetRequestContext, RequestType};
///
/// let mut ctx: GetRequestContext<String> = GetRequestContext::new();
/// ctx.set_key("my-key".to_string());
/// ctx.set_partition_id(5);
///
/// assert_eq!(ctx.get_partition_id(), 5);
/// assert_eq!(ctx.get_key(), Some(&"my-key".to_string()));
/// assert_eq!(ctx.get_request_type(), RequestType::SingleGet);
/// ```
#[derive(Debug)]
pub struct GetRequestContext<K> {
    /// Base request context
    base: RequestContext,

    /// Partition ID for this key (-1 if not set)
    partition_id: i32,

    /// Request URI to the backend server
    request_uri: Option<String>,

    /// Retry context (initialized if needed for retry)
    retry_context: Option<RetryContext>,

    /// Serialized key bytes
    serialized_key: Vec<u8>,

    /// Route/replica URL for this request
    route: String,

    /// Original key object
    key: Option<K>,
}

impl<K> GetRequestContext<K> {
    /// Create a new GET request context.
    ///
    /// # Returns
    ///
    /// A new `GetRequestContext` with:
    /// - Request type set to `SingleGet`
    /// - Partition ID set to -1 (not set)
    /// - All optional fields set to None/empty
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::client::request_context::GetRequestContext;
    ///
    /// let ctx: GetRequestContext<String> = GetRequestContext::new();
    /// assert_eq!(ctx.get_partition_id(), -1);
    /// ```
    pub fn new() -> Self {
        Self {
            base: RequestContext::new(0, RequestType::SingleGet),
            partition_id: -1,
            request_uri: None,
            retry_context: None,
            serialized_key: Vec::new(),
            route: String::new(),
            key: None,
        }
    }

    /// Get a reference to the base request context.
    pub fn base(&self) -> &RequestContext {
        &self.base
    }

    /// Get a mutable reference to the base request context.
    pub fn base_mut(&mut self) -> &mut RequestContext {
        &mut self.base
    }

    /// Get the request type (always returns `SingleGet`).
    pub fn get_request_type(&self) -> RequestType {
        RequestType::SingleGet
    }

    /// Set the key.
    pub fn set_key(&mut self, key: K) {
        self.key = Some(key);
    }

    /// Get a reference to the key.
    pub fn get_key(&self) -> Option<&K> {
        self.key.as_ref()
    }

    /// Take the key, leaving None in its place.
    pub fn take_key(&mut self) -> Option<K> {
        self.key.take()
    }

    /// Set the serialized key.
    pub fn set_serialized_key(&mut self, serialized_key: Vec<u8>) {
        self.serialized_key = serialized_key;
    }

    /// Get a reference to the serialized key.
    pub fn get_serialized_key(&self) -> &[u8] {
        &self.serialized_key
    }

    /// Get the partition ID.
    pub fn get_partition_id(&self) -> i32 {
        self.partition_id
    }

    /// Set the partition ID.
    pub fn set_partition_id(&mut self, partition_id: i32) {
        self.partition_id = partition_id;
    }

    /// Set the route.
    pub fn set_route(&mut self, route: String) {
        self.route = route;
    }

    /// Get a reference to the route.
    pub fn get_route(&self) -> &str {
        &self.route
    }

    /// Set the request URI.
    pub fn set_request_uri(&mut self, uri: String) {
        self.request_uri = Some(uri);
    }

    /// Get a reference to the request URI.
    pub fn get_request_uri(&self) -> Option<&str> {
        self.request_uri.as_deref()
    }

    /// Get a reference to the retry context.
    pub fn get_retry_context(&self) -> Option<&RetryContext> {
        self.retry_context.as_ref()
    }

    /// Get a mutable reference to the retry context.
    pub fn get_retry_context_mut(&mut self) -> Option<&mut RetryContext> {
        self.retry_context.as_mut()
    }

    /// Initialize or get the retry context.
    pub fn get_or_create_retry_context(&mut self) -> &mut RetryContext {
        self.retry_context.get_or_insert_with(RetryContext::new)
    }

    /// Create a retry request context from this context.
    ///
    /// Copies relevant fields to a new context for retry purposes:
    /// - Partition ID
    /// - Current version
    /// - Helix group ID
    /// - Serialized key
    /// - Route request map keys (already-tried routes, so replica selection can exclude them)
    /// - Sets `is_retry_request` to true
    ///
    /// # Returns
    ///
    /// A new `GetRequestContext` configured for retry with cloned key.
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::client::request_context::GetRequestContext;
    ///
    /// let mut original: GetRequestContext<String> = GetRequestContext::new();
    /// original.set_key("test-key".to_string());
    /// original.set_partition_id(5);
    /// original.base_mut().set_current_version(10);
    /// original.base_mut().set_helix_group_id(2);
    ///
    /// let retry = original.create_retry_request_context();
    /// assert_eq!(retry.get_partition_id(), 5);
    /// assert_eq!(retry.base().get_current_version(), 10);
    /// assert_eq!(retry.base().get_helix_group_id(), 2);
    /// assert!(retry.base().is_retry_request());
    /// ```
    pub fn create_retry_request_context(&self) -> Self
    where
        K: Clone,
    {
        let mut retry_ctx = Self::new();
        retry_ctx.partition_id = self.partition_id;
        retry_ctx
            .base
            .set_current_version(self.base.get_current_version());
        retry_ctx.key = self.key.clone();
        retry_ctx.serialized_key = self.serialized_key.clone();
        retry_ctx
            .base
            .set_helix_group_id(self.base.get_helix_group_id());
        retry_ctx.base.set_retry_request(true);

        // Copy route_request_map keys from the original context so that replica
        // selection during retry can exclude already-tried routes.
        // The futures are not Clone; we use a completed placeholder (SC_OK = 200)
        // since only the key set is consulted for exclusion.
        // **Java**: retryRequestContext.routeRequestMap.putAll(routeRequestMap); (implied)
        for route in self.base.get_route_request_map().keys() {
            retry_ctx
                .base
                .get_route_request_map_mut()
                .insert(route.clone(), Box::pin(std::future::ready(200i32)));
        }

        retry_ctx
    }
}

impl<K> Default for GetRequestContext<K> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_request_context_creation() {
        let ctx: GetRequestContext<String> = GetRequestContext::new();

        assert_eq!(ctx.get_partition_id(), -1);
        assert_eq!(ctx.get_request_type(), RequestType::SingleGet);
        assert!(ctx.get_key().is_none());
        assert!(ctx.get_serialized_key().is_empty());
        assert_eq!(ctx.get_route(), "");
        assert!(ctx.get_request_uri().is_none());
        assert!(ctx.get_retry_context().is_none());
    }

    #[test]
    fn test_get_request_context_key() {
        let mut ctx: GetRequestContext<String> = GetRequestContext::new();

        ctx.set_key("test-key".to_string());
        assert_eq!(ctx.get_key(), Some(&"test-key".to_string()));

        let key = ctx.take_key();
        assert_eq!(key, Some("test-key".to_string()));
        assert!(ctx.get_key().is_none());
    }

    #[test]
    fn test_get_request_context_partition_id() {
        let mut ctx: GetRequestContext<i32> = GetRequestContext::new();

        ctx.set_partition_id(42);
        assert_eq!(ctx.get_partition_id(), 42);
    }

    #[test]
    fn test_get_request_context_serialized_key() {
        let mut ctx: GetRequestContext<String> = GetRequestContext::new();

        let key_bytes = vec![1, 2, 3, 4, 5];
        ctx.set_serialized_key(key_bytes.clone());
        assert_eq!(ctx.get_serialized_key(), &key_bytes[..]);
    }

    #[test]
    fn test_get_request_context_route() {
        let mut ctx: GetRequestContext<String> = GetRequestContext::new();

        ctx.set_route("http://example.com:8080".to_string());
        assert_eq!(ctx.get_route(), "http://example.com:8080");
    }

    #[test]
    fn test_get_request_context_uri() {
        let mut ctx: GetRequestContext<String> = GetRequestContext::new();

        ctx.set_request_uri("/v1/store/key".to_string());
        assert_eq!(ctx.get_request_uri(), Some("/v1/store/key"));
    }

    #[test]
    fn test_get_request_context_retry_context() {
        let mut ctx: GetRequestContext<String> = GetRequestContext::new();

        assert!(ctx.get_retry_context().is_none());

        let retry_ctx = ctx.get_or_create_retry_context();
        retry_ctx.set_long_tail_retry_request_triggered(true);

        assert!(ctx.get_retry_context().is_some());
        assert!(
            ctx.get_retry_context()
                .unwrap()
                .is_long_tail_retry_request_triggered()
        );
    }

    #[test]
    fn test_get_request_context_base_access() {
        let mut ctx: GetRequestContext<String> = GetRequestContext::new();

        ctx.base_mut().set_helix_group_id(5);
        ctx.base_mut().set_current_version(10);

        assert_eq!(ctx.base().get_helix_group_id(), 5);
        assert_eq!(ctx.base().get_current_version(), 10);
    }

    #[test]
    fn test_create_retry_request_context() {
        let mut original: GetRequestContext<String> = GetRequestContext::new();

        original.set_key("test-key".to_string());
        original.set_partition_id(5);
        original.set_serialized_key(vec![1, 2, 3]);
        original.base_mut().set_current_version(10);
        original.base_mut().set_helix_group_id(2);
        original.base_mut().set_retry_request(false);

        let retry = original.create_retry_request_context();

        assert_eq!(retry.get_partition_id(), 5);
        assert_eq!(retry.get_serialized_key(), &[1, 2, 3]);
        assert_eq!(retry.base().get_current_version(), 10);
        assert_eq!(retry.base().get_helix_group_id(), 2);
        assert!(retry.base().is_retry_request());
        assert_eq!(retry.get_key(), Some(&"test-key".to_string()));
    }

    #[test]
    fn test_create_retry_request_context_copies_route_map_keys() {
        let mut original: GetRequestContext<String> = GetRequestContext::new();
        original.base_mut().get_route_request_map_mut().insert(
            "http://host1:8080".to_string(),
            Box::pin(std::future::ready(200i32)),
        );
        original.base_mut().get_route_request_map_mut().insert(
            "http://host2:8080".to_string(),
            Box::pin(std::future::ready(200i32)),
        );

        let retry = original.create_retry_request_context();

        let retry_map = retry.base().get_route_request_map();
        assert_eq!(retry_map.len(), 2);
        assert!(retry_map.contains_key("http://host1:8080"));
        assert!(retry_map.contains_key("http://host2:8080"));
    }

    #[test]
    fn test_get_request_context_default() {
        let ctx: GetRequestContext<i32> = GetRequestContext::default();

        assert_eq!(ctx.get_partition_id(), -1);
        assert_eq!(ctx.get_request_type(), RequestType::SingleGet);
    }
}

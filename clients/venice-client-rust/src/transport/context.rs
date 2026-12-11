//! Per-call context that the client attaches to outgoing HTTP requests.
//!
//! Every public read API takes a caller-chosen context value, for example
//! `client.get(&key, &ctx)`. The client copies that value into the
//! [`http::Extensions`] of every HTTP request the call sends (including
//! retries and scatter-gather sub-requests), where an [`HttpMiddleware`]
//! can read it, for instance to propagate tracing or request-scoped headers.
//!
//! Callers that have nothing to propagate pass [`NoContext`].
//!
//! [`HttpMiddleware`]: crate::transport::HttpMiddleware

use std::any::Any;
use std::fmt;
use std::sync::Arc;

/// A value that can travel with a client call and be attached to its HTTP requests.
///
/// Implemented for every `Clone + Send + Sync + 'static` type, which is
/// exactly what [`http::Extensions::insert`] accepts.
pub trait RequestExtension: Clone + Send + Sync + 'static {}

impl<T: Clone + Send + Sync + 'static> RequestExtension for T {}

/// Context value for calls that have nothing to attach to their requests.
///
/// Requests sent for a call made with `NoContext` carry no extension, the
/// same as the client's own background requests (metadata refreshes,
/// heartbeats, connection warmup).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NoContext;

/// The caller's context for one client call, in the form the transport applies
/// to each outgoing request.
///
/// Built once at the public entry point from the caller's value and cloned
/// cheaply (an `Arc` bump) into every spawned sub-request.
#[derive(Clone, Default)]
pub struct CallContext {
    extensions: Option<Arc<http::Extensions>>,
}

impl CallContext {
    /// A context that adds nothing to outgoing requests.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Build the context for a call made with `value`.
    ///
    /// [`NoContext`] produces an [empty](Self::empty) context, and a
    /// `CallContext` is reused as is rather than nested.
    pub fn new<C: RequestExtension>(value: &C) -> Self {
        let value_any = value as &dyn Any;
        if value_any.is::<NoContext>() {
            return Self::empty();
        }
        if let Some(call_context) = value_any.downcast_ref::<CallContext>() {
            return call_context.clone();
        }
        let mut extensions = http::Extensions::new();
        extensions.insert(value.clone());
        Self {
            extensions: Some(Arc::new(extensions)),
        }
    }

    /// Whether this context adds anything to outgoing requests.
    pub fn is_empty(&self) -> bool {
        self.extensions.is_none()
    }

    /// The caller's value, if this context was built from a value of type `T`.
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.extensions.as_ref().and_then(|ext| ext.get::<T>())
    }

    /// Copy this context's values into `request`'s extensions.
    pub fn apply_to<B>(&self, request: &mut http::Request<B>) {
        if let Some(extensions) = &self.extensions {
            request.extensions_mut().extend((**extensions).clone());
        }
    }
}

impl fmt::Debug for CallContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallContext")
            .field("is_empty", &self.is_empty())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, PartialEq)]
    struct TraceId(u64);

    #[test]
    fn test_value_is_copied_onto_request() {
        let ctx = CallContext::new(&TraceId(7));
        assert!(!ctx.is_empty());
        assert_eq!(ctx.get::<TraceId>(), Some(&TraceId(7)));

        let mut request = http::Request::new(());
        ctx.apply_to(&mut request);
        assert_eq!(request.extensions().get::<TraceId>(), Some(&TraceId(7)));
    }

    #[test]
    fn test_no_context_adds_nothing() {
        let ctx = CallContext::new(&NoContext);
        assert!(ctx.is_empty());

        let mut request = http::Request::new(());
        ctx.apply_to(&mut request);
        assert!(request.extensions().is_empty());
        assert!(request.extensions().get::<NoContext>().is_none());
    }

    #[test]
    fn test_call_context_is_reused_not_nested() {
        let ctx = CallContext::new(&TraceId(3));
        let rebuilt = CallContext::new(&ctx);
        assert_eq!(rebuilt.get::<TraceId>(), Some(&TraceId(3)));
        assert!(rebuilt.get::<CallContext>().is_none());

        assert!(CallContext::new(&CallContext::empty()).is_empty());
    }
}

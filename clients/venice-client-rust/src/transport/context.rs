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
//! State an application keeps in thread-local or task-local storage does not follow the work the
//! client does on tasks and threads of its own. An [`ExecutionContextProvider`] lets the client
//! capture it when a read starts and restore it around the read's value decoding.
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

/// Captures an application's execution context when a read starts, so the client can decode the
/// read's values under it.
///
/// Set one with `ClientConfigBuilder::execution_context_provider`. The client then calls
/// [`capture`](Self::capture) once per read, on the task that called the read, and decodes the
/// read's values under the [`CapturedContext`] it returns: a single get's value on the task running
/// the request, which with long-tail retry is a task of the client's own, and each batch-get and
/// compute route's values on the Tokio runtime's blocking pool. Typed reads run the caller's
/// `Deserialize` implementation there.
///
/// Routing and the HTTP exchange do not run under the captured context; an
/// [`HttpMiddleware`](crate::transport::HttpMiddleware) gets the read's [`RequestExtension`] value
/// instead. Metadata refreshes, heartbeats and connection warmup run on the client's background
/// tasks and belong to no read.
///
/// **Java**: `com.linkedin.venice.fastclient.ExecutionContextProvider`
pub trait ExecutionContextProvider: Send + Sync {
    /// Capture the calling task's context. The client may run the result on several threads at
    /// once and more than once.
    fn capture(&self) -> Arc<dyn CapturedContext>;
}

/// An execution context captured when a read started (see [`ExecutionContextProvider`]).
///
/// **Java**: `ExecutionContextProvider.CapturedContext`
pub trait CapturedContext: Send + Sync {
    /// Run `task` synchronously, exactly once, under this context, and restore the thread's
    /// previous context afterwards, also when `task` panics.
    fn run(&self, task: &mut dyn FnMut());
}

/// The caller's context for one client call, in the form the transport applies
/// to each outgoing request.
///
/// Built once at the public entry point from the caller's value and cloned
/// cheaply (an `Arc` bump) into every spawned sub-request.
#[derive(Clone, Default)]
pub struct CallContext {
    extensions: Option<Arc<http::Extensions>>,
    /// The execution context captured when the read started, if the client has a provider.
    execution: Option<Arc<dyn CapturedContext>>,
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
            execution: None,
        }
    }

    /// This context, carrying `execution` as the read's captured execution context.
    pub(crate) fn with_execution_context(mut self, execution: Arc<dyn CapturedContext>) -> Self {
        self.execution = Some(execution);
        self
    }

    /// Whether an execution context was captured for this read.
    pub(crate) fn has_execution_context(&self) -> bool {
        self.execution.is_some()
    }

    /// Run `work` under the read's captured execution context, or directly when none was captured.
    ///
    /// # Panics
    ///
    /// If the captured context's [`run`](CapturedContext::run) returns without running the task.
    pub(crate) fn run<T>(&self, work: impl FnOnce() -> T) -> T {
        let Some(execution) = &self.execution else {
            return work();
        };
        let mut work = Some(work);
        let mut output = None;
        execution.run(&mut || {
            if let Some(work) = work.take() {
                output = Some(work());
            }
        });
        output.expect("CapturedContext::run must run the task it is given")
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
            .field("has_execution_context", &self.has_execution_context())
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

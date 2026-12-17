use std::sync::Arc;
use std::time::SystemTime;

use relay_log::sentry::protocol::{SpanId, TraceId};
use relay_log::sentry::{self, TransactionContext};
use relay_log::{EVENT_TRACE_OP, Hub};

use crate::envelope::ItemType;
use crate::managed::ManagedEnvelope;
use crate::services::outcome::Outcome;
use relay_quotas::DataCategory;

/// Relay's part of the trace of one ingested event in Relay's own telemetry.
///
/// The trace ID is the ID of the event, so Relay and Sentry put their spans for the same event
/// into one trace without any trace context in the envelope or in the Kafka message.
///
/// The transaction starts when Relay received the envelope and finishes when this is dropped.
/// Inside a future that is bound to [`Self::hub`], [`trace_step`] and [`record_outcome_span`]
/// add children to the transaction.
pub struct EventTrace {
    transaction: Option<sentry::Transaction>,
    hub: Arc<Hub>,
}

impl EventTrace {
    /// Starts the transaction for an envelope that carries an event.
    ///
    /// Returns `None` for all other envelopes and for events that are not sampled. Transaction events have no event trace, because
    /// Relay reports its own transactions as such events.
    pub fn start(envelope: &ManagedEnvelope) -> Option<Self> {
        let event_id = envelope.envelope().event_id()?;
        let mut item_types = envelope.envelope().items().map(|item| item.ty());
        if item_types.any(|ty| *ty == ItemType::Transaction) {
            return None;
        }

        let received_at = SystemTime::from(envelope.received_at());
        let trace_id = TraceId::from(event_id.0.into_bytes());
        let context =
            TransactionContext::new_with_trace_id("relay.process_event", EVENT_TRACE_OP, trace_id);
        let transaction = sentry::start_transaction_with_timestamp(context, received_at);
        // An unsampled event must cost no more than the sampling decision. `is_sampled` is
        // deprecated because `false` also covers disabled tracing, which is no trace here as well.
        #[expect(deprecated)]
        let is_sampled = transaction.is_sampled();
        if !is_sampled {
            return None;
        }

        transaction
            .start_child_with_details(
                "queue.wait",
                "waiting for processing",
                SpanId::default(),
                received_at,
            )
            .finish();

        let hub = Arc::new(Hub::new_from_top(Hub::current()));
        hub.configure_scope(|scope| scope.set_span(Some(transaction.clone().into())));

        Some(Self {
            transaction: Some(transaction),
            hub,
        })
    }

    /// The hub that has the transaction as its current span.
    pub fn hub(&self) -> Arc<Hub> {
        Arc::clone(&self.hub)
    }
}

/// A child span of the current trace for one step of the processing.
///
/// The span finishes when this is dropped. Outside of a trace this does nothing, so a step
/// never starts a trace of its own.
pub struct TraceStep(Option<sentry::Span>);

impl TraceStep {
    /// Starts the span for the step with the given name.
    pub fn start(name: &str) -> Self {
        let parent = Hub::current().configure_scope(|scope| scope.get_span());
        Self(parent.map(|parent| parent.start_child(&format!("{EVENT_TRACE_OP}.{name}"), name)))
    }
}

impl Drop for TraceStep {
    fn drop(&mut self) {
        if let Some(span) = self.0.take() {
            span.finish();
        }
    }
}

/// Runs `f` as one step of the processing, see [`TraceStep`].
pub fn trace_step<T>(name: &str, f: impl FnOnce() -> T) -> T {
    let _step = TraceStep::start(name);
    f()
}

/// Marks the point in the current trace where Relay decided an outcome.
///
/// Does nothing outside of a trace, so an outcome never starts a trace of its own.
pub fn record_outcome_span(outcome: &Outcome, category: DataCategory, quantity: usize) {
    let Some(parent) = Hub::current().configure_scope(|scope| scope.get_span()) else {
        return;
    };

    let span = parent.start_child("outcome", &format!("outcome {outcome}"));
    span.set_data("outcome", outcome.to_string().into());
    span.set_data("outcome.category", category.name().into());
    span.set_data("outcome.quantity", quantity.into());
    if let Some(reason) = outcome.to_reason() {
        span.set_data("outcome.reason", reason.into_owned().into());
    }
    span.finish();
}

impl Drop for EventTrace {
    fn drop(&mut self) {
        if let Some(transaction) = self.transaction.take() {
            transaction.finish();
        }
    }
}

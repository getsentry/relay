use std::sync::Arc;

use relay_cogs::{AppFeature, FeatureWeights};
use relay_event_normalization::CityLookup;
use relay_event_schema::protocol::{SessionAggregates, SessionStatus, SessionUpdate};
use relay_quotas::{DataCategory, RateLimits};

use crate::Envelope;
use crate::envelope::{EnvelopeHeaders, Item, ItemCount, Items, SessionItem, SessionsItem};
use crate::managed::{Counted, Managed, ManagedEnvelope, OutcomeError, Quantities, Rejected};
use crate::processing::sessions::process::Expansion;
use crate::processing::{
    self, Context, Forward, Output, QuotaRateLimiter, RateLimited, RateLimiter,
};
use crate::services::outcome::{DiscardReason, Outcome};

mod filter;
mod process;
#[cfg(feature = "processing")]
mod store;
#[cfg(all(test, feature = "processing"))]
mod tests;

type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The sessions are rate limited.
    #[error("rate limited")]
    RateLimited(RateLimits),
    /// Sessions filtered due to a filtering rule.
    #[error("sessions filtered")]
    Filtered(relay_filter::FilterStatKey),
    /// The session item is invalid.
    #[error("invalid sesion item")]
    Invalid,
}

impl OutcomeError for Error {
    type Error = Self;

    fn consume(self) -> (Option<Outcome>, Self::Error) {
        // Currently/historically sessions do not emit outcomes. Session items are tracked
        // explicitly with `Error::billing_outcome`.
        (None, self)
    }
}

impl Error {
    /// The outcome for session items dropped because of this error.
    fn billing_outcome(&self) -> Outcome {
        match self {
            Self::RateLimited(limits) => {
                Outcome::RateLimited(limits.longest().and_then(|l| l.reason_code.clone()))
            }
            Self::Filtered(key) => Outcome::Filtered(key.clone()),
            Self::Invalid => Outcome::Invalid(DiscardReason::InvalidSession),
        }
    }
}

impl From<RateLimits> for Error {
    fn from(value: RateLimits) -> Self {
        Self::RateLimited(value)
    }
}

/// A processor for sessions, individual updates and aggregates.
pub struct SessionsProcessor {
    limiter: Arc<QuotaRateLimiter>,
    city_lookup: Option<CityLookup>,
}

impl SessionsProcessor {
    /// Creates a new [`Self`].
    pub fn new(limiter: Arc<QuotaRateLimiter>, city_lookup: Option<CityLookup>) -> Self {
        Self {
            limiter,
            city_lookup,
        }
    }
}

impl processing::Processor for SessionsProcessor {
    type Input = SerializedSessions;
    type Output = SessionsOutput;
    type Error = Error;

    fn cogs() -> FeatureWeights {
        AppFeature::Sessions.into()
    }

    fn prepare_envelope(&self, envelope: &mut ManagedEnvelope) -> Option<Managed<Self::Input>> {
        let headers = envelope.envelope().headers().clone();

        let updates: Vec<_> = envelope
            .envelope_mut()
            .drain_items::<SessionItem>()
            .collect();

        let aggregates: Vec<_> = envelope
            .envelope_mut()
            .drain_items::<SessionsItem>()
            .collect();

        if updates.is_empty() && aggregates.is_empty() {
            return None;
        }

        let work = SerializedSessions {
            headers,
            updates,
            aggregates,
        };
        Some(Managed::with_meta_from_managed_envelope(envelope, work))
    }

    async fn process(
        &self,
        sessions: Managed<Self::Input>,
        ctx: Context<'_>,
    ) -> Result<Output<Self::Output>, Rejected<Self::Error>> {
        let mut sessions = match process::expand(sessions, ctx) {
            Expansion::Continue(sessions) => sessions,
            Expansion::Forward(sessions) => {
                return Ok(Output::just(SessionsOutput::Forward(sessions)));
            }
        };

        // Filters read the country, which normalization derives from the IP address.
        process::normalize(&mut sessions, self.city_lookup.as_ref(), ctx);

        filter::filter(&mut sessions, ctx);

        let mut sessions = self.limiter.enforce_quotas(sessions, ctx).await?;

        process::scrub(&mut sessions, ctx);
        process::limit_attributes(&mut sessions, ctx);
        let (sessions, items) = process::split_items(sessions);

        let metrics = process::extract_metrics(sessions, ctx);
        Ok(Output {
            main: items.map(SessionsOutput::Items),
            metrics: Some(metrics),
            intermediates: None,
        })
    }
}

/// Output produced by the [`SessionsProcessor`].
#[derive(Debug)]
pub enum SessionsOutput {
    /// Sessions forwarded as they are, without metrics extraction.
    Forward(Managed<SerializedSessions>),
    /// Session updates written as EAP items, next to the extracted metrics.
    Items(Managed<SessionItems>),
}

impl Forward for SessionsOutput {
    fn serialize_envelope(
        self,
        _: processing::ForwardContext<'_>,
    ) -> Result<Managed<Box<Envelope>>, Rejected<()>> {
        match self {
            Self::Forward(sessions) => {
                Ok(sessions.map(|sessions, _| sessions.serialize_envelope()))
            }
            Self::Items(items) => {
                Err(items.internal_error("session items are only produced in processing Relays"))
            }
        }
    }

    #[cfg(feature = "processing")]
    fn forward_store(
        self,
        s: processing::forward::StoreHandle<'_>,
        ctx: processing::ForwardContext<'_>,
    ) -> Result<(), Rejected<()>> {
        let items = match self {
            Self::Forward(sessions) => {
                return Err(
                    sessions.internal_error("sessions should always be extracted into metrics")
                );
            }
            Self::Items(items) => items,
        };

        let received_at = items.received_at();
        let scoping = items.scoping();
        let (updates, headers) = items.split_with_context(|items| (items.updates, items.headers));

        let meta = headers.meta();
        let store_ctx = store::Context {
            received_at,
            scoping,
            retention: ctx.retention(|r| r.session.as_ref()),
            client: meta.client(),
            client_hints: meta.client_hints(),
        };

        for update in updates {
            s.send_to_store(update.map(|update, _| store::convert(update.0, &store_ctx)));
        }

        Ok(())
    }
}

/// Session updates which are written as `TRACE_ITEM_TYPE_USER_SESSION` items.
///
/// These are copies of updates which are also extracted into release health metrics.
#[derive(Debug)]
#[cfg_attr(not(feature = "processing"), expect(dead_code))]
pub struct SessionItems {
    /// Original envelope headers.
    headers: EnvelopeHeaders,
    /// Normalized, filtered and scrubbed session updates.
    updates: Vec<SessionItemUpdate>,
}

impl Counted for SessionItems {
    fn quantities(&self) -> Quantities {
        smallvec::smallvec![(DataCategory::SessionItem, self.updates.len())]
    }
}

/// A single session update written as a session item.
#[derive(Debug)]
#[cfg_attr(not(feature = "processing"), expect(dead_code))]
struct SessionItemUpdate(SessionUpdate);

impl Counted for SessionItemUpdate {
    fn quantities(&self) -> Quantities {
        smallvec::smallvec![(DataCategory::SessionItem, 1)]
    }
}

/// Returns `true` if the update is written as a session item.
///
/// Intermediate `ok` updates without errors say nothing new and are dropped. They still count
/// towards release health.
fn is_session_item(update: &SessionUpdate) -> bool {
    update.init || update.status != SessionStatus::Ok || update.errors > 0
}

/// Spans in their serialized state, as transported in an envelope.
#[derive(Debug)]
pub struct SerializedSessions {
    /// Original envelope headers.
    headers: EnvelopeHeaders,

    /// A list of sessions waiting to be processed.
    updates: Vec<SessionItem>,
    /// A list of session aggregates waiting to be processed.
    aggregates: Vec<SessionsItem>,
}

impl SerializedSessions {
    fn serialize_envelope(self) -> Box<Envelope> {
        let mut items = Items::with_capacity(self.updates.len() + self.aggregates.len());
        items.extend(self.updates.into_iter().map(Item::from));
        items.extend(self.aggregates.into_iter().map(Item::from));
        Envelope::from_parts(self.headers, items)
    }
}

impl Counted for SerializedSessions {
    fn quantities(&self) -> Quantities {
        smallvec::smallvec![(
            DataCategory::Session,
            item_count(&self.updates) + item_count(&self.aggregates),
        )]
    }
}

#[derive(Debug)]
pub struct ExpandedSessions {
    /// Original envelope headers.
    headers: EnvelopeHeaders,

    /// A list of parsed session updates.
    updates: Vec<SessionUpdate>,
    /// A list of parsed session aggregates.
    aggregates: Vec<SessionAggregates>,
    /// Whether the updates for which [`is_session_item`] holds are also counted, and billed, as
    /// [`DataCategory::SessionItem`].
    billed: bool,
}

impl ExpandedSessions {
    fn item_quantity(&self) -> usize {
        match self.billed {
            true => self.updates.iter().filter(|u| is_session_item(u)).count(),
            false => 0,
        }
    }

    fn session_quantity(&self) -> usize {
        let aggregates = self
            .aggregates
            .iter()
            .map(|agg| agg.aggregates.len())
            .sum::<usize>();

        self.updates.len() + aggregates
    }
}

impl Counted for ExpandedSessions {
    fn quantities(&self) -> Quantities {
        let mut quantities = smallvec::smallvec![(DataCategory::Session, self.session_quantity())];

        let items = self.item_quantity();
        if items > 0 {
            quantities.push((DataCategory::SessionItem, items));
        }

        quantities
    }
}

impl RateLimited for Managed<ExpandedSessions> {
    type Output = Self;
    type Error = Error;

    async fn enforce<R>(
        mut self,
        mut rate_limiter: R,
        _: Context<'_>,
    ) -> Result<Self::Output, Rejected<Self::Error>>
    where
        R: RateLimiter,
    {
        let scoping = self.scoping();

        let limits = rate_limiter
            .try_consume(
                &scoping.item(DataCategory::Session),
                self.session_quantity(),
            )
            .await;
        if !limits.is_empty() {
            let error = Error::from(limits);
            drop_items(&mut self, error.billing_outcome());
            return Err(self.reject_err(error));
        }

        // Session item quotas only drop the session items, release health keeps all sessions.
        let items = self.item_quantity();
        if items > 0 {
            let limits = rate_limiter
                .try_consume(&scoping.item(DataCategory::SessionItem), items)
                .await;
            if !limits.is_empty() {
                drop_items(&mut self, Error::from(limits).billing_outcome());
            }
        }

        Ok(self)
    }
}

/// Drops all session items, but keeps the sessions for release health.
fn drop_items(sessions: &mut Managed<ExpandedSessions>, outcome: Outcome) {
    sessions.modify(|sessions, records| {
        let items = sessions.item_quantity();
        if items > 0 {
            records.reject_err(outcome, (DataCategory::SessionItem, items));
        }
        sessions.billed = false;
    });
}

fn item_count<T: ItemCount>(items: &[T]) -> usize {
    items
        .iter()
        .map(|item| item.item_count().unwrap_or(1) as usize)
        .sum()
}

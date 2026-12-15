//! This module contains the trait for items that can be filtered by Inbound Filters, plus
//! the implementation for [`Event`].
use relay_conventions::attributes::{
    BROWSER__NAME, BROWSER__VERSION, CLIENT__ADDRESS, SENTRY__IS_LOCALHOST, SENTRY__RELEASE,
    SENTRY__SEGMENT__NAME, URL__FULL, USER_AGENT__ORIGINAL,
};
use url::Url;

use relay_event_schema::protocol::{
    Attributes, Csp, Event, EventType, Exception, LogEntry, OurLog, Replay, SessionAggregates,
    SessionUpdate, Span, SpanV2, TraceMetric, Values,
};
/// A user agent returned from [`Filterable::user_agent`].
#[derive(Clone, Debug, Default)]
pub struct UserAgent<'a> {
    /// The raw, unparsed user agent string, if available.
    pub raw: Option<&'a str>,
    /// A already fully parsed user agent, if available.
    pub parsed: Option<relay_ua::UserAgent<'a>>,
}

impl<'a> UserAgent<'a> {
    /// Parses the raw user agent, if it is not already parsed and returns it.
    pub fn parsed(&mut self) -> Option<&'_ relay_ua::UserAgent<'a>> {
        match &mut self.parsed {
            Some(parsed) => Some(parsed),
            parsed @ None => {
                *parsed = Some(relay_ua::parse_user_agent(self.raw?));
                parsed.as_ref()
            }
        }
    }
}

/// A data item to which filters can be applied.
pub trait Filterable {
    /// The data type exposed as `$datatype` in generic filter conditions.
    fn datatype(&self) -> &'static str;

    /// The CSP report contained in the item. Only for CSP reports.
    fn csp(&self) -> Option<&Csp> {
        None
    }

    /// The exception values of the item. Only for error events.
    fn exceptions(&self) -> Option<&Values<Exception>> {
        None
    }

    /// The IP address of the client that sent the data.
    fn ip_addr(&self) -> Option<&str> {
        None
    }

    /// The logentry message. Only for error events.
    fn logentry(&self) -> Option<&LogEntry> {
        None
    }

    /// The release string of the data item.
    fn release(&self) -> Option<&str> {
        None
    }

    /// The transaction name. Only for transaction events.
    fn transaction(&self) -> Option<&str> {
        None
    }

    /// The URL from which the request originates. Used for localhost filtering.
    fn url(&self) -> Option<Url> {
        None
    }

    /// The user agent of the client that sent the data.
    fn user_agent(&self) -> UserAgent<'_> {
        Default::default()
    }

    /// Retrieves a request headers from the item.
    ///
    /// For example this is used for localhost filtering by inspecting relevant headers that may
    /// be included in the `request.headers` of an error.
    ///
    /// This **does not** return header information from the request that reached relay.
    fn header(&self, _header_name: &str) -> Option<&str> {
        None
    }
}

impl Filterable for Event {
    fn datatype(&self) -> &'static str {
        self.ty.value().map_or("event", EventType::as_str)
    }

    fn csp(&self) -> Option<&Csp> {
        if self.ty.value() != Some(&EventType::Csp) {
            return None;
        }
        self.csp.value()
    }

    fn exceptions(&self) -> Option<&Values<Exception>> {
        self.exceptions.value()
    }

    fn ip_addr(&self) -> Option<&str> {
        let user = self.user.value()?;
        Some(user.ip_address.value()?.as_ref())
    }

    fn logentry(&self) -> Option<&LogEntry> {
        self.logentry.value()
    }

    fn release(&self) -> Option<&str> {
        self.release.as_str()
    }

    fn transaction(&self) -> Option<&str> {
        if self.ty.value() != Some(&EventType::Transaction) {
            return None;
        }
        self.transaction.as_str()
    }

    fn url(&self) -> Option<Url> {
        let url_str = self.request.value()?.url.value()?;
        Url::parse(url_str).ok()
    }

    fn user_agent(&self) -> UserAgent<'_> {
        UserAgent {
            raw: self.user_agent(),
            parsed: None,
        }
    }

    fn header(&self, header_name: &str) -> Option<&str> {
        self.request
            .value()?
            .headers
            .value()?
            .get_header(header_name)
    }
}

impl Filterable for Replay {
    fn datatype(&self) -> &'static str {
        "replay"
    }

    fn ip_addr(&self) -> Option<&str> {
        let user = self.user.value()?;
        Some(user.ip_address.value()?.as_ref())
    }

    fn release(&self) -> Option<&str> {
        self.release.as_str()
    }

    fn url(&self) -> Option<Url> {
        let url_str = self.request.value()?.url.value()?;
        Url::parse(url_str).ok()
    }

    fn user_agent(&self) -> UserAgent<'_> {
        UserAgent {
            raw: self.user_agent(),
            parsed: None,
        }
    }

    fn header(&self, header_name: &str) -> Option<&str> {
        self.request
            .value()?
            .headers
            .value()?
            .get_header(header_name)
    }
}

impl Filterable for Span {
    fn datatype(&self) -> &'static str {
        "span"
    }

    fn ip_addr(&self) -> Option<&str> {
        self.data
            .value()?
            .get_value_with_deprecations(CLIENT__ADDRESS)?
            .as_str()
    }

    fn release(&self) -> Option<&str> {
        self.data
            .value()?
            .get_value_with_deprecations(SENTRY__RELEASE)?
            .as_str()
    }

    fn transaction(&self) -> Option<&str> {
        self.data
            .value()?
            .get_value_with_deprecations(SENTRY__SEGMENT__NAME)?
            .as_str()
    }

    fn url(&self) -> Option<Url> {
        let url_str = self
            .data
            .value()?
            .get_value_with_deprecations(URL__FULL)?
            .as_str()?;
        Url::parse(url_str).ok()
    }

    fn user_agent(&self) -> UserAgent<'_> {
        let raw = self
            .data
            .value()
            .and_then(|data| data.get_value_with_deprecations(USER_AGENT__ORIGINAL))
            .and_then(|value| value.as_str());
        UserAgent { raw, parsed: None }
    }
}

impl Filterable for SessionUpdate {
    fn datatype(&self) -> &'static str {
        "session"
    }

    fn ip_addr(&self) -> Option<&str> {
        self.attributes
            .ip_address
            .as_ref()
            .map(|addr| addr.as_str())
    }

    fn release(&self) -> Option<&str> {
        Some(&self.attributes.release)
    }

    fn user_agent(&self) -> UserAgent<'_> {
        UserAgent {
            raw: self.attributes.user_agent.as_deref(),
            parsed: None,
        }
    }
}

impl Filterable for SessionAggregates {
    fn datatype(&self) -> &'static str {
        "session"
    }

    fn ip_addr(&self) -> Option<&str> {
        self.attributes
            .ip_address
            .as_ref()
            .map(|addr| addr.as_str())
    }

    fn release(&self) -> Option<&str> {
        Some(&self.attributes.release)
    }

    fn user_agent(&self) -> UserAgent<'_> {
        UserAgent {
            raw: self.attributes.user_agent.as_deref(),
            parsed: None,
        }
    }
}

macro_rules! impl_for_attributes {
    ($ty:ty, $name:literal) => {
        impl Filterable for $ty {
            fn datatype(&self) -> &'static str {
                $name
            }

            fn ip_addr(&self) -> Option<&str> {
                let attributes = self.attributes.value()?;

                // If the SDK indicates this really is a localhost request, use this information
                // to provide the IP to filter on.
                let is_localhost = attributes
                    .get_value(SENTRY__IS_LOCALHOST)
                    .and_then(|v| v.as_bool());
                if let Some(true) = is_localhost {
                    return Some("127.0.0.1");
                }

                // Otherwise fall back to the more generic client address.
                //
                // This may be inferred from Relay (even for requests happening on localhost),
                // and therefore is just the fallback.
                //
                // This may happen for example for single page applications running in the browser,
                // they really are on `localhost` but Relay infers the internet ip address.
                self.attributes
                    .value()?
                    .get_value(CLIENT__ADDRESS)?
                    .as_str()
            }

            fn release(&self) -> Option<&str> {
                self.attributes
                    .value()?
                    .get_value(SENTRY__RELEASE)?
                    .as_str()
            }

            fn transaction(&self) -> Option<&str> {
                self.attributes
                    .value()?
                    .get_value(SENTRY__SEGMENT__NAME)?
                    .as_str()
            }

            fn url(&self) -> Option<Url> {
                let url = self.attributes.value()?.get_value(URL__FULL)?.as_str()?;
                Url::parse(url).ok()
            }

            fn user_agent(&self) -> UserAgent<'_> {
                user_agent_from_attributes(&self.attributes)
            }
        }
    };
}

impl_for_attributes!(SpanV2, "span");
impl_for_attributes!(OurLog, "log");
impl_for_attributes!(TraceMetric, "trace_metric");

fn user_agent_from_attributes(attributes: &relay_protocol::Annotated<Attributes>) -> UserAgent<'_> {
    let parsed = (|| {
        let attributes = attributes.value()?;

        let family = attributes.get_value(BROWSER__NAME)?.as_str()?;
        let version = attributes.get_value(BROWSER__VERSION)?.as_str()?;
        let mut parts = version.splitn(3, '.');

        Some(relay_ua::UserAgent {
            family: family.into(),
            major: parts.next().map(Into::into),
            minor: parts.next().map(Into::into),
            patch: parts.next().map(Into::into),
        })
    })();

    let raw = attributes
        .value()
        .and_then(|attr| attr.get_value(USER_AGENT__ORIGINAL))
        .and_then(|ua| ua.as_str());

    UserAgent { raw, parsed }
}

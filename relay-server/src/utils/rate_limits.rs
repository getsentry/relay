use std::fmt::Write;

use relay_profiling::ProfileType;
use relay_quotas::{
    DataCategory, Dimension, DimensionMap, QuotaScope, RateLimit, RateLimitScope, RateLimits,
    ReasonCode, Scoping,
};
use smallvec::SmallVec;
use url::form_urlencoded;

use crate::envelope::{AttachmentParentType, AttachmentType, Envelope, Item, ItemHeaderKey};
use crate::integrations::Integration;

/// Name of the rate limits header.
pub const RATE_LIMITS_HEADER: &str = "X-Sentry-Rate-Limits";

/// Formats the `X-Sentry-Rate-Limits` header.
///
/// The optional sixth field is a URL-encoded query string keyed by item header names.
/// Skip the entire limit if any dimension cannot be encoded, since omitting a key
/// would broaden the limit.
pub fn format_rate_limits(rate_limits: &RateLimits) -> String {
    let mut header = String::new();

    for rate_limit in rate_limits {
        let Some(dimensions) = format_dimensions(&rate_limit.dimensions) else {
            continue;
        };

        if !header.is_empty() {
            header.push_str(", ");
        }

        write!(header, "{}:", rate_limit.retry_after.remaining_seconds()).ok();

        for (index, category) in rate_limit.categories.iter().enumerate() {
            if index > 0 {
                header.push(';');
            }
            write!(header, "{category}").ok();
        }

        write!(header, ":{}", rate_limit.scope.name()).ok();

        if let Some(ref reason_code) = rate_limit.reason_code {
            write!(header, ":{reason_code}").ok();
        } else if !rate_limit.namespaces.is_empty() || !dimensions.is_empty() {
            header.push(':'); // Empty reason code.
        }

        for (index, namespace) in rate_limit.namespaces.iter().enumerate() {
            header.push(if index == 0 { ':' } else { ';' });
            write!(header, "{namespace}").ok();
        }

        if !dimensions.is_empty() {
            if rate_limit.namespaces.is_empty() {
                header.push(':'); // Empty namespaces.
            }

            header.push(':');
            header.push_str(&dimensions);
        }
    }

    header
}

fn format_dimensions(dimensions: &DimensionMap) -> Option<String> {
    if dimensions.is_empty() {
        return Some(String::new());
    }

    let mut pairs = SmallVec::<[_; 2]>::new();
    for (&dimension, value) in dimensions.iter() {
        let key = ItemHeaderKey::from_quota_dimension(dimension)?;
        pairs.push((key, value.value.as_str()));
    }

    // Encode each pair so ':' and ',' inside values cannot split fields or limits.
    serde_urlencoded::to_string(pairs.as_slice()).ok()
}

fn parse_dimensions(query: &str) -> DimensionMap {
    form_urlencoded::parse(query.as_bytes())
        .map(|(name, value)| {
            // Dropping an unknown key would broaden the limit.
            let dimension = name
                .parse::<ItemHeaderKey>()
                .map(ItemHeaderKey::into_quota_dimension)
                .unwrap_or(Dimension::Unknown);
            (dimension, value.into_owned())
        })
        .collect()
}

/// Parses the `X-Sentry-Rate-Limits` header.
pub fn parse_rate_limits(scoping: &Scoping, string: &str) -> RateLimits {
    let mut rate_limits = RateLimits::new();

    for limit in string.split(',') {
        let limit = limit.trim();
        if limit.is_empty() {
            continue;
        }

        let mut components = limit.split(':');

        let retry_after = match components.next().and_then(|s| s.parse().ok()) {
            Some(retry_after) => retry_after,
            None => continue,
        };

        let categories = components
            .next()
            .unwrap_or("")
            .split(';')
            .filter(|category| !category.is_empty())
            .map(DataCategory::from_name)
            .collect();

        let quota_scope = QuotaScope::from_name(components.next().unwrap_or(""));
        let scope = RateLimitScope::for_quota(scoping, quota_scope);

        let reason_code = components
            .next()
            .filter(|s| !s.is_empty())
            .map(ReasonCode::new);

        let namespace = components
            .next()
            .unwrap_or("")
            .split(';')
            .filter(|s| !s.is_empty())
            .filter_map(|s| s.parse().ok())
            .collect();

        let dimensions = components.next().map(parse_dimensions).unwrap_or_default();

        rate_limits.add(RateLimit {
            categories,
            scope,
            reason_code,
            retry_after,
            namespaces: namespace,
            dimensions,
        });
    }

    rate_limits
}

/// Collection of all transaction profile quantities.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProfileQuantities {
    /// All transaction profiles in the backend category.
    pub backend: usize,
    /// All transaction profiles in the ui category.
    pub ui: usize,
    /// All transaction profiles, includes profiles in the backend and ui categories as well as
    /// profiles which are in neither category.
    pub total: usize,
}

/// A summary of `Envelope` contents.
///
/// Aggregates header-derived quantities and relationships for early filtering, accounting and
/// telemetry. Transaction payloads are never parsed to build this summary.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default)]
pub struct EnvelopeSummary {
    /// The category of the first event creator, counted once per envelope.
    pub event_category: Option<DataCategory>,

    /// Total attachment storage across all parent types.
    pub attachment_bytes: usize,
    pub attachment_count: usize,

    /// An attachment that does not create an event is present, even if already rate limited.
    pub has_plain_attachments: bool,
    /// Counted attachments are present for the corresponding parent type.
    pub has_event_attachments: bool,
    pub has_span_attachments: bool,
    pub has_trace_attachments: bool,

    /// Metrics items require client backoff even when they carry no accounting quantities.
    pub has_metrics: bool,

    /// The number of all session updates.
    pub session_quantity: usize,

    /// The number of profiles.
    pub profile_quantity: ProfileQuantities,

    /// The number of replays.
    pub replay_quantity: usize,

    /// The number of user reports (legacy item type for user feedback).
    pub user_report_quantity: usize,

    /// Whether an unrejected legacy user report participates in quota checks.
    pub has_user_reports: bool,

    /// The number of monitor check-ins.
    pub monitor_quantity: usize,

    /// The number of log for the log product sent.
    pub log_item_quantity: usize,

    /// The number of log bytes for the log product sent, in bytes
    pub log_byte_quantity: usize,

    /// Secondary number of transactions.
    ///
    /// This is 0 for envelopes which contain a transaction,
    /// only secondary transaction quantity should be tracked here,
    /// these are for example transaction counts extracted from metrics.
    ///
    /// A "primary" transaction is contained within the envelope,
    /// marking the envelope data category a [`DataCategory::Transaction`].
    pub secondary_transaction_quantity: usize,

    /// See `secondary_transaction_quantity`.
    pub secondary_span_quantity: usize,

    /// Standalone spans, transaction roots and embedded spans declared in transaction headers.
    /// Missing embedded-span counts are calculated only when a transaction is rejected.
    pub span_quantity: usize,

    /// The payload size of this envelope.
    pub payload_size: usize,

    /// The number of profile chunks in this envelope.
    pub profile_chunk_quantity: usize,
    /// The number of UI profile chunks in this envelope.
    pub profile_chunk_ui_quantity: usize,

    /// The number of trace metrics in this envelope.
    pub trace_metric_quantity: usize,

    /// The number of trace metric bytes in this envelope.
    pub trace_metric_byte_quantity: usize,
}

impl EnvelopeSummary {
    /// Creates an empty summary.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Creates an envelope summary and aggregates the given envelope.
    pub fn compute(envelope: &Envelope) -> Self {
        Self::compute_items(envelope.items())
    }

    /// Summarizes the original items without parsing payloads or constructing per-item quantities.
    pub fn compute_items<'a>(items: impl IntoIterator<Item = &'a Item>) -> Self {
        let mut summary = Self::empty();

        for item in items {
            let data = item.data();
            let rate_limited = data.rate_limited();
            if !rate_limited {
                if let Some(source) = data.source_quantities() {
                    summary.secondary_transaction_quantity += source.transactions;
                    summary.secondary_span_quantity += source.spans;
                }
                summary.payload_size += data.len();
            }

            // Event contributions and metric backoffs remain relevant even for marked items.
            let count = if !rate_limited {
                item.item_count().unwrap_or(1) as usize
            } else {
                0
            };

            match item {
                Item::Event(_) | Item::UnrealReport(_) => {
                    summary.event_category.get_or_insert(DataCategory::Error);
                }
                Item::Security(_) | Item::RawSecurity(_) => {
                    summary.event_category.get_or_insert(DataCategory::Security);
                }
                Item::UserReportV2(_) => {
                    summary
                        .event_category
                        .get_or_insert(DataCategory::UserReportV2);
                }
                Item::UserReport(_) => {
                    summary.user_report_quantity += count;
                    summary.has_user_reports |= !rate_limited;
                }
                Item::Session(_) | Item::Sessions(_) => summary.session_quantity += count,
                Item::ReplayEvent(_) | Item::ReplayRecording(_) | Item::ReplayVideo(_) => {
                    summary.replay_quantity += count;
                }
                Item::CheckIn(_) => summary.monitor_quantity += count,
                Item::Span(_) => summary.span_quantity += count,
                Item::MetricBuckets(_) => summary.has_metrics = true,
                Item::FormData(_) | Item::ClientReport(_) | Item::Unknown(_) => {}
                Item::Log(item) => {
                    summary.log_item_quantity += count;
                    if !rate_limited {
                        summary.log_byte_quantity += item.data().len().max(1);
                    }
                }
                Item::TraceMetric(item) => {
                    summary.trace_metric_quantity += count;
                    if !rate_limited {
                        summary.trace_metric_byte_quantity += item.data().len().max(1);
                    }
                }
                Item::Transaction(item) => {
                    summary
                        .event_category
                        .get_or_insert(DataCategory::Transaction);
                    if !rate_limited {
                        summary.span_quantity += 1 + item.span_count().unwrap_or(0) as usize;
                    }
                }
                Item::Profile(item) => {
                    summary.profile_quantity.total += count;
                    match item.profile_type() {
                        Some(ProfileType::Backend) => summary.profile_quantity.backend += count,
                        Some(ProfileType::Ui) => summary.profile_quantity.ui += count,
                        None => {}
                    }
                }
                Item::ProfileChunk(item) => match item.profile_type() {
                    Some(ProfileType::Backend) => summary.profile_chunk_quantity += count,
                    Some(ProfileType::Ui) => summary.profile_chunk_ui_quantity += count,
                    None => {}
                },
                Item::Integration(item) => match item.integration_header() {
                    Some(Integration::Errors(_)) => {
                        summary.event_category.get_or_insert(DataCategory::Error);
                    }
                    Some(Integration::Spans(_)) => {
                        summary.span_quantity += count;
                    }
                    Some(Integration::Logs(_)) => {
                        summary.log_item_quantity += count;
                        if !rate_limited {
                            summary.log_byte_quantity += item.data().len().max(1);
                        }
                    }
                    Some(Integration::TraceMetrics(_)) => {
                        summary.trace_metric_quantity += count;
                        if !rate_limited {
                            summary.trace_metric_byte_quantity += item.data().len().max(1);
                        }
                    }
                    _ => {}
                },
                Item::Attachment(item) => {
                    let parent = item.attachment_parent_type();
                    // Event-parent item bundles contribute only to the event.
                    if !rate_limited
                        && !(item.attachment_type() == AttachmentType::ItemBundle
                            && matches!(parent, AttachmentParentType::Event))
                    {
                        summary.attachment_count += 1;
                        summary.attachment_bytes += item.attachment_body_size();
                        match parent {
                            AttachmentParentType::Event => summary.has_event_attachments = true,
                            AttachmentParentType::Span => summary.has_span_attachments = true,
                            AttachmentParentType::Trace => summary.has_trace_attachments = true,
                        }
                    }
                    if item.carries_event_payload() {
                        summary.event_category.get_or_insert(DataCategory::Error);
                    } else {
                        summary.has_plain_attachments = true;
                    }
                }
            }
        }

        summary
    }
}

#[cfg(test)]
mod tests {
    use relay_base_schema::organization::OrganizationId;
    use relay_base_schema::project::{ProjectId, ProjectKey};
    use relay_metrics::MetricNamespace;
    use relay_quotas::RetryAfter;
    use smallvec::smallvec;

    use super::*;
    use crate::envelope::MetricBucketsItem;
    use crate::envelope::SourceQuantities;
    use crate::extractors::RequestMeta;

    #[test]
    fn test_format_rate_limits() {
        let mut rate_limits = RateLimits::new();

        // Add a generic rate limit for all categories.
        rate_limits.add(RateLimit {
            categories: Default::default(),
            scope: RateLimitScope::Organization(OrganizationId::new(42)),
            reason_code: Some(ReasonCode::new("my_limit")),
            retry_after: RetryAfter::from_secs(42),
            namespaces: smallvec![],
            dimensions: DimensionMap::default(),
        });

        // Add a more specific rate limit for just one category.
        rate_limits.add(RateLimit {
            categories: [DataCategory::Transaction, DataCategory::Security].into(),
            scope: RateLimitScope::Project(ProjectId::new(21)),
            reason_code: None,
            retry_after: RetryAfter::from_secs(4711),
            namespaces: smallvec![],
            dimensions: DimensionMap::default(),
        });

        let formatted = format_rate_limits(&rate_limits);
        let expected = "42::organization:my_limit, 4711:transaction;security:project";
        assert_eq!(formatted, expected);
    }

    #[test]
    fn test_format_rate_limits_namespace() {
        let mut rate_limits = RateLimits::new();

        // Rate limit with reason code and namespace.
        rate_limits.add(RateLimit {
            categories: [DataCategory::MetricBucket].into(),
            scope: RateLimitScope::Organization(OrganizationId::new(42)),
            reason_code: Some(ReasonCode::new("my_limit")),
            retry_after: RetryAfter::from_secs(42),
            namespaces: smallvec![MetricNamespace::Transactions, MetricNamespace::Spans],
            dimensions: DimensionMap::default(),
        });

        // Rate limit without reason code.
        rate_limits.add(RateLimit {
            categories: [DataCategory::MetricBucket].into(),
            scope: RateLimitScope::Organization(OrganizationId::new(42)),
            reason_code: None,
            retry_after: RetryAfter::from_secs(42),
            namespaces: smallvec![MetricNamespace::Spans],
            dimensions: DimensionMap::default(),
        });

        let formatted = format_rate_limits(&rate_limits);
        let expected = "42:metric_bucket:organization:my_limit:transactions;spans, 42:metric_bucket:organization::spans";
        assert_eq!(formatted, expected);
    }

    #[test]
    fn test_rate_limit_dimensions() {
        let scoping = Scoping {
            organization_id: OrganizationId::new(42),
            project_id: ProjectId::new(21),
            project_key: ProjectKey::parse("a94ae32be2584e0bbd7a4cbb95971fee").unwrap(),
            key_id: Some(17),
        };
        let header = concat!(
            "42:monitor:organization:::environment=prod%2C+a%26b%3D%2B%25&slug=nightly%3Abackup, ",
            "60:monitor:project:slug_quota::slug=nightly, ",
            "10:metric_bucket:key:my_limit:transactions;spans:environment=",
        );

        let limits = parse_rate_limits(&scoping, header);
        assert_eq!(format_rate_limits(&limits), header);
        let dimensions: Vec<_> = limits.into_iter().map(|limit| limit.dimensions).collect();
        assert_eq!(
            dimensions,
            [
                DimensionMap::from([
                    (Dimension::CheckInEnvironment, "prod, a&b=+%"),
                    (Dimension::CheckInSlug, "nightly:backup"),
                ]),
                DimensionMap::from([(Dimension::CheckInSlug, "nightly")]),
                DimensionMap::from([(Dimension::CheckInEnvironment, "")]),
            ]
        );
    }

    #[test]
    fn test_dimension_header_alias() {
        let dimensions = parse_dimensions("sentry_environment=prod%3Aeast");
        assert_eq!(
            dimensions,
            DimensionMap::from([(Dimension::CheckInEnvironment, "prod:east")])
        );

        assert_eq!(
            format_dimensions(&dimensions).as_deref(),
            Some("environment=prod%3Aeast")
        );
    }

    #[test]
    fn test_parse_unknown_dimension() {
        for query in ["slug=nightly&future=value", "slug=nightly&release=value"] {
            assert_eq!(
                parse_dimensions(query),
                DimensionMap::from([
                    (Dimension::CheckInSlug, "nightly"),
                    (Dimension::Unknown, "value"),
                ])
            );
        }
    }

    #[test]
    fn test_format_skips_limits_with_unknown_dimensions() {
        let scoping = Scoping {
            organization_id: OrganizationId::new(42),
            project_id: ProjectId::new(21),
            project_key: ProjectKey::parse("a94ae32be2584e0bbd7a4cbb95971fee").unwrap(),
            key_id: Some(17),
        };
        for selector in ["region=eu", "slug=nightly&region=eu"] {
            let unsupported = format!("60:monitor:project:::{selector}");
            let limits = parse_rate_limits(&scoping, &unsupported);
            assert_eq!(format_rate_limits(&limits), "");

            let header =
                format!("42:error:organization, {unsupported}, 10:monitor:key:::slug=daily");
            let limits = parse_rate_limits(&scoping, &header);
            assert_eq!(
                format_rate_limits(&limits),
                "42:error:organization, 10:monitor:key:::slug=daily"
            );
        }
    }

    #[test]
    fn test_parse_invalid_rate_limits() {
        let scoping = Scoping {
            organization_id: OrganizationId::new(42),
            project_id: ProjectId::new(21),
            project_key: ProjectKey::parse("a94ae32be2584e0bbd7a4cbb95971fee").unwrap(),
            key_id: Some(17),
        };

        assert!(parse_rate_limits(&scoping, "").is_ok());
        assert!(parse_rate_limits(&scoping, "invalid").is_ok());
        assert!(parse_rate_limits(&scoping, ",,,").is_ok());
    }

    #[test]
    fn test_parse_rate_limits() {
        let scoping = Scoping {
            organization_id: OrganizationId::new(42),
            project_id: ProjectId::new(21),
            project_key: ProjectKey::parse("a94ae32be2584e0bbd7a4cbb95971fee").unwrap(),
            key_id: Some(17),
        };

        // contains "foobar", an unknown scope that should be mapped to Unknown
        let formatted =
            "42::organization:my_limit, invalid, 4711:foobar;transaction;security:project";
        let rate_limits: Vec<RateLimit> =
            parse_rate_limits(&scoping, formatted).into_iter().collect();

        assert_eq!(
            rate_limits,
            vec![
                RateLimit {
                    categories: Default::default(),
                    scope: RateLimitScope::Organization(OrganizationId::new(42)),
                    reason_code: Some(ReasonCode::new("my_limit")),
                    retry_after: rate_limits[0].retry_after,
                    namespaces: smallvec![],
                    dimensions: DimensionMap::default(),
                },
                RateLimit {
                    categories: [
                        DataCategory::Unknown,
                        DataCategory::Transaction,
                        DataCategory::Security,
                    ]
                    .into(),
                    scope: RateLimitScope::Project(ProjectId::new(21)),
                    reason_code: None,
                    retry_after: rate_limits[1].retry_after,
                    namespaces: smallvec![],
                    dimensions: DimensionMap::default(),
                }
            ]
        );

        assert_eq!(42, rate_limits[0].retry_after.remaining_seconds());
        assert_eq!(4711, rate_limits[1].retry_after.remaining_seconds());
    }

    #[test]
    fn test_parse_rate_limits_namespace() {
        let scoping = Scoping {
            organization_id: OrganizationId::new(42),
            project_id: ProjectId::new(21),
            project_key: ProjectKey::parse("a94ae32be2584e0bbd7a4cbb95971fee").unwrap(),
            key_id: Some(17),
        };

        let formatted = "42:metric_bucket:organization::transactions;spans";
        let rate_limits: Vec<RateLimit> =
            parse_rate_limits(&scoping, formatted).into_iter().collect();

        assert_eq!(
            rate_limits,
            vec![RateLimit {
                categories: [DataCategory::MetricBucket].into(),
                scope: RateLimitScope::Organization(OrganizationId::new(42)),
                reason_code: None,
                retry_after: rate_limits[0].retry_after,
                namespaces: smallvec![MetricNamespace::Transactions, MetricNamespace::Spans],
                dimensions: DimensionMap::default(),
            }]
        );
    }

    #[test]
    fn test_parse_rate_limits_empty_namespace() {
        let scoping = Scoping {
            organization_id: OrganizationId::new(42),
            project_id: ProjectId::new(21),
            project_key: ProjectKey::parse("a94ae32be2584e0bbd7a4cbb95971fee").unwrap(),
            key_id: Some(17),
        };

        // notice the trailing colon
        let formatted = "42:metric_bucket:organization:some_reason:";
        let rate_limits: Vec<RateLimit> =
            parse_rate_limits(&scoping, formatted).into_iter().collect();

        assert_eq!(
            rate_limits,
            vec![RateLimit {
                categories: [DataCategory::MetricBucket].into(),
                scope: RateLimitScope::Organization(OrganizationId::new(42)),
                reason_code: Some(ReasonCode::new("some_reason")),
                retry_after: rate_limits[0].retry_after,
                namespaces: smallvec![],
                dimensions: DimensionMap::default(),
            }]
        );
    }

    #[test]
    fn test_parse_rate_limits_only_unknown() {
        let scoping = Scoping {
            organization_id: OrganizationId::new(42),
            project_id: ProjectId::new(21),
            project_key: ProjectKey::parse("a94ae32be2584e0bbd7a4cbb95971fee").unwrap(),
            key_id: Some(17),
        };

        let formatted = "42:foo;bar:organization";
        let rate_limits: Vec<RateLimit> =
            parse_rate_limits(&scoping, formatted).into_iter().collect();

        assert_eq!(
            rate_limits,
            vec![RateLimit {
                categories: [DataCategory::Unknown, DataCategory::Unknown].into(),
                scope: RateLimitScope::Organization(OrganizationId::new(42)),
                reason_code: None,
                retry_after: rate_limits[0].retry_after,
                namespaces: smallvec![],
                dimensions: DimensionMap::default(),
            },]
        );
    }
    #[test]
    fn test_source_quantity_for_total_quantity() {
        let dsn = "https://e12d836b15bb49d7bbf99e64295d995b:@sentry.io/42"
            .parse()
            .unwrap();
        let request_meta = RequestMeta::new(dsn);

        let mut envelope = Envelope::from_request(None, request_meta);

        let mut item = MetricBucketsItem::new();
        item.data_mut().set_source_quantities(SourceQuantities {
            transactions: 5,
            spans: 0,
            buckets: 5,
        });
        envelope.add_item(item);

        let mut item = MetricBucketsItem::new();
        item.data_mut().set_source_quantities(SourceQuantities {
            transactions: 2,
            spans: 0,
            buckets: 3,
        });
        envelope.add_item(item);

        let summary = EnvelopeSummary::compute(&envelope);

        assert_eq!(summary.secondary_transaction_quantity, 7);
    }
}

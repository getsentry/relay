use std::collections::HashMap;

use chrono::{DateTime, Utc};
use relay_event_schema::protocol::{Attributes, SpanId, TraceAttachmentMeta};
use relay_protocol::{Annotated, Value};
use relay_quotas::Scoping;
use sentry_protos::snuba::v1::{AnyValue, TraceItem, TraceItemType, any_value};

use crate::managed::{Counted, Managed, Quantities, Rejected};
use crate::processing::Retention;
use crate::processing::trace_attachments::types::ExpandedAttachment;
use crate::processing::utils::store::{
    extract_client_sample_rate, extract_conversation_id, extract_meta_attributes,
    extract_session_id, proto_timestamp, quantities_to_trace_item_outcomes, uuid_to_item_id,
};
use crate::services::objectstore::StoreTraceAttachment;
use crate::services::outcome::{DiscardReason, Outcome};

/// The trace item attribute that carries the content type of the attachment.
pub const CONTENT_TYPE_ATTRIBUTE: &str = "sentry.content-type";

/// Converts an expanded attachment to a storable unit.
pub fn convert(
    attachment: Managed<ExpandedAttachment>,
    retention: Retention,
    server_sample_rate: Option<f64>,
) -> Result<Managed<StoreTraceAttachment>, Rejected<()>> {
    let scoping = attachment.scoping();
    let received_at = attachment.received_at();
    attachment.try_map(|attachment, _record_keeper| {
        let quantities = attachment.quantities();

        let ExpandedAttachment {
            parent_id,
            meta,
            body,
        } = attachment;
        let ctx = Context {
            span_id: parent_id.and_then(|p| p.as_span_id()),
            received_at,
            scoping,
            retention,
            server_sample_rate,
        };
        let content_type = meta.value().and_then(|m| m.content_type.value().cloned());
        let filename = meta.value().and_then(|m| m.filename.value().cloned());
        let trace_item = attachment_to_trace_item(meta, quantities, ctx)
            .ok_or(Outcome::Invalid(DiscardReason::InvalidTraceAttachment))?;

        Ok::<_, Outcome>(StoreTraceAttachment {
            trace_item,
            body,
            content_type,
            filename,
            retention: retention.standard,
        })
    })
}

/// Context for converting an attachment to a trace item.
#[derive(Debug, Clone, Copy)]
struct Context {
    /// Received time.
    received_at: DateTime<Utc>,
    /// Item scoping.
    scoping: Scoping,
    /// Item retention.
    #[cfg(feature = "processing")]
    retention: Retention,
    /// Server-side sample rate.
    server_sample_rate: Option<f64>,
    /// The ID of the span that owns the attachment.
    span_id: Option<SpanId>,
}

fn attachment_to_trace_item(
    meta: Annotated<TraceAttachmentMeta>,
    quantities: Quantities,
    ctx: Context,
) -> Option<TraceItem> {
    let meta = meta.into_value()?;
    let annotated_meta = extract_meta_attributes(&meta, &meta.attributes);
    let TraceAttachmentMeta {
        trace_id,
        attachment_id,
        timestamp,
        filename,
        content_type,
        attributes,
        other: _,
    } = meta;

    let fields = Fields {
        content_type: content_type.into_value()?,
        filename: filename.into_value(),
        span_id: ctx.span_id,
    };

    let attributes = attributes.into_value().unwrap_or_default();

    let client_sample_rate = extract_client_sample_rate(&attributes).unwrap_or(1.0);
    let conversation_id = extract_conversation_id(&attributes).unwrap_or_default();
    let session_id = extract_session_id(&attributes).unwrap_or_default();

    let trace_item = TraceItem {
        organization_id: ctx.scoping.organization_id.value(),
        project_id: ctx.scoping.project_id.value(),
        trace_id: trace_id.into_value()?.to_string(),
        item_id: uuid_to_item_id(*attachment_id.into_value()?),
        item_type: TraceItemType::Attachment.into(),
        timestamp: Some(proto_timestamp(timestamp.into_value()?.0)),
        attributes: convert_attributes(annotated_meta, attributes, fields),
        client_sample_rate,
        server_sample_rate: ctx.server_sample_rate.unwrap_or(1.0),
        conversation_id,
        session_id,
        retention_days: ctx.retention.standard as u32,
        received: Some(proto_timestamp(ctx.received_at)),
        downsampled_retention_days: ctx.retention.downsampled as u32,
        outcomes: Some(quantities_to_trace_item_outcomes(quantities, ctx.scoping)),
    };
    Some(trace_item)
}

struct Fields {
    content_type: String,
    filename: Option<String>,
    span_id: Option<SpanId>,
}

// TODO: remove code-duplication between logs, trace metrics and attachments.
fn convert_attributes(
    meta: HashMap<String, AnyValue>,
    attributes: Attributes,
    fields: Fields,
) -> HashMap<String, AnyValue> {
    let mut result = meta;
    result.reserve(attributes.0.len() + 5);

    for (name, attribute) in attributes {
        let value = attribute
            .into_value()
            .and_then(|v| v.value.value.into_value());

        let Some(value) = value else {
            continue;
        };

        let Some(value) = (match value {
            Value::Bool(v) => Some(any_value::Value::BoolValue(v)),
            Value::I64(v) => Some(any_value::Value::IntValue(v)),
            Value::U64(v) => i64::try_from(v).ok().map(any_value::Value::IntValue),
            Value::F64(v) => Some(any_value::Value::DoubleValue(v)),
            Value::String(v) => Some(any_value::Value::StringValue(v)),
            Value::Array(_) | Value::Object(_) => {
                debug_assert!(false, "unsupported attachment attribute value");
                None
            }
        }) else {
            continue;
        };

        result.insert(name, AnyValue { value: Some(value) });
    }

    let Fields {
        content_type,
        filename,
        span_id,
    } = fields;

    result.insert(
        CONTENT_TYPE_ATTRIBUTE.to_owned(),
        AnyValue {
            value: Some(any_value::Value::StringValue(
                content_type.as_str().to_owned(),
            )),
        },
    );

    // See https://opentelemetry.io/docs/specs/semconv/registry/attributes/file/#file-name.
    if let Some(filename) = filename {
        result.insert(
            "file.name".to_owned(),
            AnyValue {
                value: Some(any_value::Value::StringValue(filename)),
            },
        );
    }

    if let Some(span_id) = span_id {
        result.insert(
            "sentry.span_id".to_owned(),
            AnyValue {
                value: Some(any_value::Value::StringValue(span_id.to_string())),
            },
        );
    }

    result
}

#[cfg(test)]
mod tests {
    use relay_base_schema::organization::OrganizationId;
    use relay_base_schema::project::ProjectId;
    use relay_protocol::FromValue;

    use super::*;

    #[test]
    fn test_attachment_conversation_and_session_id() {
        let meta = TraceAttachmentMeta::from_value(
            serde_json::json!({
                "trace_id": "5b8efff798038103d269b633813fc60c",
                "attachment_id": "0193ec7f25d07e4a9b1c6f2d8e3a4b5c",
                "timestamp": 946684800.0,
                "content_type": "text/plain",
                "attributes": {
                    "gen_ai.conversation.id": {
                        "value": "conversation-123",
                        "type": "string"
                    },
                    "session.id": {
                        "value": "3f8a1c52-9d7e-4b60-8c1f-2e5d7a9b0c34",
                        "type": "string"
                    }
                }
            })
            .into(),
        );
        let ctx = Context {
            received_at: DateTime::from_timestamp(1, 0).unwrap(),
            scoping: Scoping {
                organization_id: OrganizationId::new(1),
                project_id: ProjectId::new(42),
                project_key: "12333333333333333333333333333333".parse().unwrap(),
                key_id: Some(3),
            },
            retention: Retention {
                standard: 42,
                downsampled: 43,
            },
            server_sample_rate: None,
            span_id: None,
        };

        let item = attachment_to_trace_item(meta, Quantities::new(), ctx).unwrap();

        assert_eq!(item.conversation_id, "conversation-123");
        assert_eq!(item.session_id, "3f8a1c52-9d7e-4b60-8c1f-2e5d7a9b0c34");
    }
}

//! Wire headers and forward-compatible item metadata.

use std::collections::BTreeMap;
use std::fmt;

use relay_quotas::{Dimension, DimensionMap, ReasonCode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ItemType, SourceQuantities};

/// AN item header stored in [`ItemHeaders`].
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemHeaderKey {
    /// Content length of the item.
    ///
    /// Can be omitted if the item does not contain new lines. In this case, the item payload is
    /// parsed until the first newline is encountered.
    Length,
    /// The amount of contained items.
    ///
    /// This header is required for all items that are transmitted in an envelope [`crate::envelope::ItemContainer`].
    /// The amount specified must match the amount of items contained in the container exactly.
    ///
    /// Failing to specify the count or a mismatching count will be treated as an invalid envelope.
    ItemCount,
    /// If this is an attachment item, this may contain the attachment type.
    AttachmentType,
    /// Content type of the payload.
    ContentType,
    /// If this is an attachment item, this may contain the original file name.
    Filename,
    /// The platform this item was produced for.
    ///
    /// Used for [`ItemType::Profile`] and [`ItemType::ProfileChunk`].
    /// It contains the same platform as specified in the profile chunk payload,
    /// hoisted into the header to be able to determine the correct data category.
    ///
    /// This is currently considered optional for profile chunks, but may change
    /// to required in the future.
    Platform,
    /// The number of spans in the `event.spans` array.
    ///
    /// Should never be set except for transaction items.
    ///
    /// When a transaction is dropped before spans were extracted from a transaction,
    /// this number is used to emit correct outcomes for the spans category.
    ///
    /// This number does *not* count the transaction itself.
    SpanCount,
    /// Whether the event has been _fully_ normalized.
    ///
    /// If the event has been partially normalized, this flag is false. By
    /// default, all Relays run some normalization.
    ///
    /// Currently only used for events.
    FullyNormalized,
    /// `false` if the sampling decision is "drop".
    ///
    /// In the most common use case, the item is dropped when the sampling decision is "drop".
    /// For profiles with the feature enabled, however, we keep all profile items and mark the ones
    /// for which the transaction was dropped as `sampled: false`.
    Sampled,
    /// Content length of an optional meta segment that might be contained in the item.
    ///
    /// For the time being such an meta segment is only present for trace attachments.
    MetaLength,
    /// Parent span entity that this item is associated with, if any.
    ///
    /// For the time being only applicable if the item is a trace attachment.
    SpanId,
    /// Size of the attachment that an attachment placeholder represents.
    ///
    /// Only valid in combination with [`ContentType::AttachmentRef`](crate::envelope::ContentType::AttachmentRef).
    /// This untrusted header is used to emit negative outcomes, but must not be used for consistent
    /// rate limiting.
    AttachmentLength,
    /// The Sentry release stored in a header.
    SentryRelease,
    /// The Sentry environment stored in a header.
    SentryEnvironment,
}

/// The value of an item header.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
struct ItemHeaderValue(serde_json::Value);

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct CommonItemHeaders {
    /// If this is an attachment item, this may contain the storage key in case it is uploaded to objectstore.
    ///
    /// NOTE: This is internal-only and not exposed into the Envelope.
    #[serde(default, skip)]
    stored_key: Option<String>,
    /// The routing_hint may be used to specify how the envelpope should be routed in when
    /// published to Kafka.
    #[serde(default, skip)]
    routing_hint: Option<Uuid>,
    /// Indicates that this item is being rate limited.
    ///
    /// By default, rate limited items are immediately removed from Envelopes. For processing,
    /// native crash reports still need to be retained. These attachments are marked with the
    /// `rate_limited` header, which signals to the processing pipeline that the attachment should
    /// not be persisted after processing.
    ///
    /// NOTE: This is internal-only and not exposed into the Envelope.
    #[serde(default, skip)]
    rate_limited: bool,
    /// The reason code of the rate limit that marked this item as `rate_limited`.
    ///
    /// NOTE: This is internal-only and not exposed into the Envelope.
    #[serde(default, skip)]
    rate_limit_reason: Option<ReasonCode>,
    /// Contains the amount of events this item was generated and aggregated from.
    ///
    /// A [metrics buckets](`ItemType::MetricBuckets`) item contains metrics extracted and
    /// aggregated from (currently) transactions and profiles.
    ///
    /// This information can not be directly inferred from the item itself anymore.
    /// The amount of events this item/metric represents is instead stored here.
    ///
    /// NOTE: This is internal-only and not exposed into the Envelope.
    #[serde(default, skip)]
    source_quantities: Option<SourceQuantities>,

    /// The dimensions that this item can be rate-limited by, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dimensions: Option<BTreeMap<Dimension, String>>,

    /// Other attributes for forward compatibility.
    #[serde(flatten)]
    inner: BTreeMap<MaybeKnown<ItemHeaderKey>, ItemHeaderValue>,
}

/// Wire headers used while parsing, before the tag selects an owning variant.
#[derive(Clone, Deserialize, Serialize)]
pub struct ItemHeaders {
    #[serde(rename = "type")]
    ty: ItemType,
    #[serde(flatten)]
    data: CommonItemHeaders,
}
impl ItemHeaders {
    /// Returns the wire tag of this item.
    #[cfg(test)]
    pub fn ty(&self) -> &ItemType {
        &self.ty
    }

    /// Separates the wire tag from the shared headers.
    pub fn into_parts(self) -> (ItemType, CommonItemHeaders) {
        (self.ty, self.data)
    }
}

impl std::ops::Deref for ItemHeaders {
    type Target = CommonItemHeaders;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}
impl std::ops::DerefMut for ItemHeaders {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.data
    }
}
#[derive(Serialize)]
pub struct ItemHeadersRef<'a> {
    #[serde(rename = "type")]
    ty: &'a ItemType,
    #[serde(flatten)]
    data: &'a CommonItemHeaders,
}
impl<'a> ItemHeadersRef<'a> {
    /// Borrows the wire tag and shared headers for serialization.
    pub fn new(ty: &'a ItemType, data: &'a CommonItemHeaders) -> Self {
        Self { ty, data }
    }
}

impl fmt::Debug for ItemHeadersRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.data.debug_with_type(f, Some(self.ty))
    }
}
impl CommonItemHeaders {
    /// Returns the internal objectstore key, if present.
    pub fn stored_key(&self) -> Option<&str> {
        self.stored_key.as_deref()
    }

    /// Records the internal objectstore key.
    pub fn set_stored_key(&mut self, stored_key: String) {
        self.stored_key = Some(stored_key);
    }

    /// Returns the internal `routing_hint` value.
    pub fn routing_hint(&self) -> Option<Uuid> {
        self.routing_hint
    }

    /// Sets the internal `routing_hint` value.
    pub fn set_routing_hint(&mut self, routing_hint: Uuid) {
        self.routing_hint = Some(routing_hint);
    }

    /// Returns the internal `rate_limited` value.
    pub fn rate_limited(&self) -> bool {
        self.rate_limited
    }

    /// Sets the internal `rate_limited` value.
    pub fn set_rate_limited(&mut self, rate_limited: bool) {
        self.rate_limited = rate_limited;
    }

    /// Returns the internal `rate_limit_reason` value.
    pub fn rate_limit_reason(&self) -> Option<&ReasonCode> {
        self.rate_limit_reason.as_ref()
    }

    /// Sets the internal `rate_limit_reason` value.
    pub fn set_rate_limit_reason(&mut self, rate_limit_reason: Option<ReasonCode>) {
        self.rate_limit_reason = rate_limit_reason;
    }

    /// Returns the internal `source_quantities` value.
    pub fn source_quantities(&self) -> Option<SourceQuantities> {
        self.source_quantities
    }

    /// Sets the internal `source_quantities` value.
    pub fn set_source_quantities(&mut self, source_quantities: SourceQuantities) {
        self.source_quantities = Some(source_quantities);
    }

    pub fn dimensions(&self) -> Option<DimensionMap> {
        let Some(dims) = &self.dimensions else {
            return None;
        };

        Some(DimensionMap::new(dims.clone()))
    }

    pub fn set_dimensions(&mut self, dims: BTreeMap<Dimension, String>) {
        self.dimensions = Some(dims);
    }

    pub fn contains(&self, key: ItemHeaderKey) -> bool {
        self.inner.contains_key(&MaybeKnown::Known(key))
    }

    pub fn get<'a, T>(&'a self, key: ItemHeaderKey) -> Option<T>
    where
        T: Deserialize<'a>,
    {
        self.inner
            .get(&MaybeKnown::Known(key))
            .and_then(|v| T::deserialize(&v.0).ok())
    }

    pub fn try_get<'a, T>(&'a self, key: ItemHeaderKey) -> Result<Option<T>, serde_json::Error>
    where
        T: Deserialize<'a>,
    {
        self.inner
            .get(&MaybeKnown::Known(key))
            .map(|v| T::deserialize(&v.0))
            .transpose()
    }

    pub fn set<T>(&mut self, key: ItemHeaderKey, value: T) -> &mut Self
    where
        T: Serialize,
    {
        let value = serde_json::to_value(value).expect("header value must be json serializable");
        self.inner
            .insert(MaybeKnown::Known(key), ItemHeaderValue(value));
        self
    }

    pub fn set_or_remove<T>(&mut self, key: ItemHeaderKey, value: Option<T>) -> &mut Self
    where
        T: Serialize,
    {
        if let Some(value) = value {
            self.set(key, value);
        } else {
            self.inner.remove(&MaybeKnown::Known(key));
        }
        self
    }

    fn debug_with_type(&self, f: &mut fmt::Formatter<'_>, ty: Option<&ItemType>) -> fmt::Result {
        let Self {
            stored_key,
            routing_hint,
            rate_limited,
            rate_limit_reason,
            source_quantities,
            inner,
            dimensions,
        } = self;

        let mut map = f.debug_map();

        if let Some(ty) = ty {
            map.entry(&"type", ty);
        }
        if let Some(stored_key) = stored_key {
            map.entry(&"stored_key", stored_key);
        }
        if let Some(routing_hint) = routing_hint {
            map.entry(&"routing_hint", routing_hint);
        }
        if *rate_limited {
            map.entry(&"rate_limited", rate_limited);
        }
        if let Some(rate_limit_reason) = rate_limit_reason {
            map.entry(&"rate_limit_reason", rate_limit_reason);
        }
        if let Some(source_quantities) = source_quantities {
            map.entry(&"source_quantities", source_quantities);
        }
        if let Some(dimensions) = dimensions {
            map.entry(&"dimensions", dimensions);
        }

        for (k, v) in inner {
            match k {
                MaybeKnown::Known(v) => map.key(&v),
                MaybeKnown::Unknown(s) => map.key(&s),
            };

            match &v.0 {
                serde_json::Value::Null => map.value(&"null"),
                serde_json::Value::Bool(b) => map.value(&b),
                serde_json::Value::Number(number) => {
                    if let Some(n) = number.as_u128() {
                        map.value(&n)
                    } else if let Some(n) = number.as_f64() {
                        map.value(&n)
                    } else {
                        map.value(&number)
                    }
                }
                serde_json::Value::String(s) => map.value(&s),
                v @ serde_json::Value::Array(_) => map.value(&v),
                v @ serde_json::Value::Object(_) => map.value(&v),
            };
        }

        map.finish()
    }
}

impl fmt::Debug for CommonItemHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.debug_with_type(f, None)
    }
}
/// An item key which is potentially known to Relay.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(untagged)]
enum MaybeKnown<T> {
    /// An item known to this Relay.
    Known(T),
    /// An unknown item.
    ///
    /// Kept for forward compatibility.
    Unknown(String),
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use serde_json::json;

    use super::*;
    use crate::envelope::{CheckInItem, ContentType, Item};

    fn parse_item(header: serde_json::Value) -> Result<Item, crate::envelope::EnvelopeError> {
        Item::parse(Bytes::from(format!("{header}\n{{}}\n"))).map(|(item, _)| item)
    }

    #[test]
    fn test_dimensions_round_trip() {
        let header = json!({
            "type": "check_in",
            "length": 2,
            "dimensions": {"checkInEnvironment": "prod", "checkInSlug": "cron1"},
        });
        let item = parse_item(header.clone()).unwrap();

        assert_eq!(
            item.data().headers().dimensions(),
            Some(DimensionMap::from([
                (Dimension::CheckInEnvironment, "prod"),
                (Dimension::CheckInSlug, "cron1"),
            ]))
        );
        assert_eq!(serde_json::to_value(item.wire_headers()).unwrap(), header);
    }

    #[test]
    fn test_dimensions_absent_not_serialized() {
        let mut item = CheckInItem::new();
        item.data_mut().set_payload(ContentType::Json, "{}");
        let item = Item::from(item);

        assert_eq!(item.data().headers().dimensions(), None);
        let value = serde_json::to_value(item.wire_headers()).unwrap();
        assert!(value.get("dimensions").is_none(), "{value}");
    }

    #[test]
    fn test_set_dimensions_serializes_wire_names() {
        let mut item = CheckInItem::new();
        item.data_mut().set_payload(ContentType::Json, "{}");
        item.data_mut()
            .headers_mut()
            .set_dimensions(BTreeMap::from([
                (Dimension::CheckInEnvironment, String::new()),
                (Dimension::CheckInSlug, "my-monitor".to_owned()),
            ]));
        let item = Item::from(item);

        let value = serde_json::to_value(item.wire_headers()).unwrap();
        assert_eq!(
            value["dimensions"],
            json!({"checkInEnvironment": "", "checkInSlug": "my-monitor"})
        );
    }

    #[test]
    fn test_dimensions_unknown_name_parses_as_unknown() {
        let item = parse_item(json!({
            "type": "check_in",
            "dimensions": {"checkInSlug": "cron1", "someFutureDimension": "x"},
        }))
        .unwrap();

        let dims = item.data().headers().dimensions().unwrap();
        assert_eq!(dims.len(), 2);
        assert_eq!(dims.get(&Dimension::CheckInSlug).unwrap().value, "cron1");
        assert_eq!(
            dims.get(&Dimension::Unknown("someFutureDimension".to_owned()))
                .unwrap()
                .value,
            "x"
        );
    }

    #[test]
    fn test_unknown_dimensions_parse_roundtrip() {
        let item = parse_item(json!({
            "type": "check_in",
            "dimensions": {"checkInSlug": "cron1", "someFutureDimension": "x", "somethingElse": "y"},
        }))
        .unwrap();

        let item_json = serde_json::to_string(item.data().headers()).unwrap();
        let expected = r#"{"dimensions":{"checkInSlug":"cron1","someFutureDimension":"x","somethingElse":"y"}}"#;

        assert_eq!(expected, item_json);
    }

    #[test]
    fn test_dimensions_malformed_value_rejects_item() {
        // Documents current behavior: a malformed `dimensions` header fails item parsing.
        for dimensions in [
            json!("foo"),
            json!(["checkInSlug"]),
            json!({"checkInSlug": 1}),
        ] {
            let result = parse_item(json!({"type": "check_in", "dimensions": dimensions}));
            assert!(result.is_err(), "expected error for {dimensions}");
        }
    }
}

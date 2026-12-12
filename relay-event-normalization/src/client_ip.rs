//! Client IP invariants:
//!
//! Embedded transaction spans inherit City and ASN from the event. Relay skips IP
//! resolution and lookup on each child's `client.address` and `user.ip_address`.
//!
//! ## Envelope item coverage
//!
//! ASN lookup requires `projects:relay-client-asn-lookup` and a local ASN database.
//!
//! | Payload | IP source for enrichment | Derived ASN |
//! | --- | --- | --- |
//! | Raw CSP report | Connection at ingestion | Event tags after conversion |
//! | Errors, messages, classified CSP, feedback v2 | Event IP | Event tags |
//! | Transaction segment and embedded children | Event IP | Span attributes |
//! | Standalone span | Span address | Span attributes |
//! | Replay event | Event IP | Replay tags |
//! | Logs, trace metrics | Address attributes | None |
//! | Sessions, session aggregates | `attrs.ip_address` marker | None |
//! | Other items | No lookup on the item itself | None |
//!
//! A raw CSP report has no Sentry user or request environment. Relay forwards the
//! converted event as a `security` item, which can already carry `user.ip_address`.
//! Crash attachments can produce an error event. Legacy user reports have no IP field.
//!
//! ## Event and replay IP resolution
//!
//! - Keep a concrete `user.ip_address`. When backfilling, CSP prefers the connection IP
//!   and other events prefer `REMOTE_ADDR`. Resolve request `{{auto}}` independently.
//! - An explicit user `{{auto}}` permits connection backfill when inference is enabled.
//!   With no user IP, connection backfill requires SDK opt-in or legacy JavaScript, Cocoa, or ObjC.
//! - SDK `infer_ip: "never"` disables user IP backfill. City and opt-in ASN may still
//!   use the connection IP.
//!
//! ## City and ASN
//!
//! - Events and replay metadata apply request IP rules before backfilling the user.
//!   City and opt-in ASN may use an IP even when storage is disabled or scrubbing removes it.
//!   If `REMOTE_ADDR` is the only source and is scrubbed, keep eligible enrichment
//!   without copying the IP to the user or deriving a user ID from it.
//! - Skip City lookup when `user.geo` is supplied or marked as modified. Skip ASN lookup
//!   when either destination field is supplied or marked as modified. Honor destination PII rules.
//! - With the default normalization level, a processing Relay skips City and ASN on events
//!   already fully normalized by a trusted Relay.
//!
//! City lookup with IP storage disabled: <https://github.com/getsentry/relay/pull/4586>.
//!
//! ## User identity
//!
//! - Inbound filters read the normalized event user before user PII rules run. Embedded
//!   spans inherit the accepted user’s scrubbed identity.
//! - IP validation discards hashes. To keep affected-user counts accurate, move the hash
//!   to `user.id` when no other identifier survives. See <https://github.com/getsentry/relay/pull/692>.
//! - Only a hash covering the entire concrete IP qualifies. Partial hashes,
//!   masks and fixed replacements cannot supply a fallback ID.
//! - `user.id` must start empty with no metadata.
//! - Prefer the advanced hash, even if legacy rules later remove the IP.
//!   After both passes, any ID, ID metadata, email, or username blocks the fallback.
//! - Apply `user.id` rules to the fallback and mark `user.ip_address` as removed.
//!   Always clear a connection IP admitted only for hashing. Only its hash may supply the ID.
//!
//! ## Span enrichment
//!
//! - Legacy standalone spans infer missing `client.address`. Span containers
//!   require version 2 with `infer_ip: "auto"` for missing-address inference.
//! - Explicit `{{auto}}` markers on either address request the connection IP,
//!   even with `infer_ip: "never"`.
//! - After inference, prefer `client.address` over `user.ip_address`. Only IP
//!   literals qualify. A hostname, socket name, or modified address blocks fallback.
//! - Preserve ASN already supplied or scrubbed on a transaction segment or embedded span.
//! - Standalone spans use the same eligible address for City and ASN. Span PII rules
//!   apply to the derived attributes.

use std::cell::LazyCell;
use std::net::IpAddr;

use relay_conventions::attributes::{
    CLIENT__ADDRESS, CLIENT__AS__NUMBER, CLIENT__AS__ORGANIZATION, USER__GEO__CITY,
    USER__GEO__COUNTRY_CODE, USER__GEO__REGION, USER__GEO__SUBDIVISION, USER__GEO__SUBREGION,
    USER__IP_ADDRESS,
};
use relay_event_schema::processor::{ProcessingAction, ProcessingResult, ValueType};
use relay_event_schema::protocol::{
    Attributes, AutoInferSetting, ClientSdkInfo, Context, Event, EventType, Geo,
    IpAddr as ProtocolIp, ParsedIp, Request, SpanData, SpanV2, Tags, User,
};
use relay_pii::ProjectPii;
use relay_pii::UserIpRetention::{ApplyRules, HashOnly};
use relay_protocol::{Annotated, RemarkType, Value};

use self::Unavailable::{MarkedModified, Missing};
use crate::span::country_subregion::Subregion;
use crate::{AsnLookup, CityLookup, NormalizationConfig};

const ASN_KEYS: [&str; 2] = [CLIENT__AS__NUMBER, CLIENT__AS__ORGANIZATION];

/// Whether a remark records a change to the field, including a change to only part of its value.
fn has_modifying_remark<T>(field: &Annotated<T>) -> bool {
    field.meta().iter_remarks().any(|remark| match remark.ty {
        RemarkType::Annotated => false,
        RemarkType::Removed
        | RemarkType::Substituted
        | RemarkType::Masked
        | RemarkType::Pseudonymized
        | RemarkType::Encrypted => true,
    })
}

/// Read a present value when its remarks permit using it as a source.
pub fn value_without_modifying_remark<T>(field: &Annotated<T>) -> Option<&T> {
    field.value().filter(|_| !has_modifying_remark(field))
}

/// Result of resolving an IP before inbound filtering.
#[derive(Default)]
pub struct ResolvedClientIp {
    enrichment_ip: Option<IpAddr>,
    // A transport IP admitted only for hashing must never become a filterable user field.
    hash_only_ip: Option<ProtocolIp>,
}

impl ResolvedClientIp {
    /// Address eligible for City and ASN lookup.
    pub fn enrichment_ip(&self) -> Option<IpAddr> {
        self.enrichment_ip
    }

    /// Apply user PII after inbound filtering and before deriving span tags.
    pub fn scrub_user(self, user: &mut Annotated<User>, rules: ProjectPii<'_>) -> ProcessingResult {
        if let Some(ip) = self.hash_only_ip {
            let user = user.get_or_insert_with(User::default);
            user.ip_address.set_value(Some(ip));
            rules.scrub_event_user(user, HashOnly)?;
        } else if let Some(user) = user.value_mut() {
            rules.scrub_event_user(user, ApplyRules)?;
        }
        Ok(())
    }
}

/// Process the event's user IP and geo, then enrich event tags or transaction spans with ASN.
pub fn process_event_ip(
    event: &mut Event,
    config: &NormalizationConfig<'_>,
    rules: ProjectPii<'_>,
) -> Result<ResolvedClientIp, ProcessingAction> {
    let resolved = process_user_ip_and_geo(
        &mut event.request,
        &mut event.user,
        ClientIpConfig {
            platform: event.platform.as_str(),
            sdk: event.client_sdk.value(),
            client_ip: config.client_ip,
            city_lookup: config.city_lookup,
            infer_ip_address: config.infer_ip_address,
            security_report: event.csp.value().is_some(),
        },
        rules,
    )?;
    if let Some(db) = config.asn_lookup {
        if event.ty.value() == Some(&EventType::Transaction) {
            enrich_transaction_asn(event, resolved.enrichment_ip, db, rules);
        } else {
            enrich_asn_tags(&mut event.tags, resolved.enrichment_ip, db);
        }
    }
    Ok(resolved)
}

/// Fill missing ASN tags from the same address used for the event's City lookup.
pub fn enrich_asn_tags(tags: &mut Annotated<Tags>, ip: Option<IpAddr>, db: &AsnLookup) {
    if !blocks_asn_enrichment(tags, |tags, k| tags.0.contains(k))
        && let Some((number, org)) = ip.and_then(|ip| db.lookup(ip))
    {
        let tags = &mut tags.get_or_insert_with(Tags::default).0;
        tags.insert(
            CLIENT__AS__NUMBER.into(),
            Annotated::new(number.to_string()),
        );
        if let Some(org) = org {
            tags.insert(
                CLIENT__AS__ORGANIZATION.into(),
                Annotated::new(org.to_owned()),
            );
        }
    }
}

/// Inputs used to resolve a user IP on events and replays.
pub struct ClientIpConfig<'a> {
    pub platform: Option<&'a str>,
    pub sdk: Option<&'a ClientSdkInfo>,
    pub client_ip: Option<IpAddr>,
    pub city_lookup: Option<&'a CityLookup>,
    pub infer_ip_address: bool,
    pub security_report: bool,
}

/// A missing field permits fallback. A modifying remark on the field or a parent stops it.
enum Unavailable {
    Missing,
    MarkedModified,
}

fn field_value_mut<T>(field: &mut Annotated<T>) -> Result<&mut T, Unavailable> {
    if has_modifying_remark(field) {
        return Err(MarkedModified);
    }
    field.value_mut().as_mut().ok_or(Missing)
}

/// Update the request payload's marker and read a concrete address only when needed for fallback.
fn normalize_request_ip(
    request: &mut Annotated<Request>,
    transport: Option<IpAddr>,
    use_request: bool,
) -> Result<ProtocolIp, Unavailable> {
    let env = field_value_mut(&mut field_value_mut(request)?.env)?;
    let field = field_value_mut(env.get_mut("REMOTE_ADDR").ok_or(Missing)?)?;
    match field.as_str() {
        // Resolve the marker in the request payload even if another source supplies the user IP.
        Some(ProtocolIp::AUTO_MARKER) => {
            let Some(ip) = transport else {
                env.remove("REMOTE_ADDR");
                return Err(Missing);
            };
            *field = Value::String(ip.to_string());
            use_request.then(|| ProtocolIp::from(ip)).ok_or(Missing)
        }
        // Parse a literal only when the request can supply the user IP.
        Some(text) if use_request => ProtocolIp::parse(text).map_err(|_| Missing),
        // Leave the payload as received when there is no request candidate to read.
        _ => Err(Missing),
    }
}

fn infer_ip_setting(sdk: Option<&ClientSdkInfo>) -> AutoInferSetting {
    sdk.and_then(|sdk| sdk.settings.value())
        .map(|settings| settings.infer_ip())
        .unwrap_or_default()
}

/// Normalize the request and user IPs and fill missing `user.geo` from the City database.
/// Return the address for ASN lookup and any IP reserved for hashing after filtering.
pub fn process_user_ip_and_geo(
    request: &mut Annotated<Request>,
    user: &mut Annotated<User>,
    config: ClientIpConfig<'_>,
    rules: ProjectPii<'_>,
) -> Result<ResolvedClientIp, ProcessingAction> {
    let infer = infer_ip_setting(config.sdk);
    let transport = config.client_ip.filter(|_| {
        infer != AutoInferSetting::Never
            && (config.infer_ip_address
                || rules.advanced.is_some_and(|r| !r.applications.is_empty()))
    });
    let supplied = field_value_mut(user).and_then(|user| {
        let ip = field_value_mut(&mut user.ip_address)?.parsed();
        if ip == ParsedIp::Auto {
            user.ip_address.set_value(None);
        }
        Ok(ip)
    });
    let csp_connection = transport.filter(|_| config.security_report && config.infer_ip_address);
    let use_request = matches!(supplied, Ok(ParsedIp::Auto) | Err(Missing))
        && csp_connection.is_none()
        && infer != AutoInferSetting::Never;
    let remote = normalize_request_ip(request, transport, use_request);
    rules.scrub_request_env(request)?;

    let connection_retention = if config.infer_ip_address {
        ApplyRules
    } else {
        HashOnly
    };
    let (enrichment_ip, backfill, ip_retention) = match (supplied, remote) {
        // Keep a concrete event IP, including one filled by an upstream Relay.
        (Ok(ParsedIp::Address(ip)), _) => (Some(ip), None, ApplyRules),
        // A replacement value or a modifying remark blocks lookup and fallback.
        (Ok(ParsedIp::Replacement) | Err(MarkedModified), _) => (None, None, ApplyRules),

        // A browser report without a user IP uses the connection for backfill.
        (_, _) if let Some(ip) = csp_connection => (Some(ip), Some(ip.into()), ApplyRules),
        // A modifying remark on the request, environment, or address blocks connection fallback.
        (_, Err(MarkedModified)) => (None, None, ApplyRules),
        // Look up the original request IP. Copy it to the user only if it survives request PII.
        (_, Ok(ip)) => match ip.parsed() {
            ParsedIp::Address(address) => {
                let survives = request
                    .value()
                    .and_then(|r| r.env.value()?.get("REMOTE_ADDR"))
                    .and_then(value_without_modifying_remark)
                    .and_then(Value::as_str)
                    .is_some();
                (Some(address), survives.then_some(ip), ApplyRules)
            }
            ParsedIp::Auto | ParsedIp::Replacement => (None, None, ApplyRules),
        },

        // An explicit user marker requests a connection backfill on any platform.
        (Ok(ParsedIp::Auto), Err(Missing)) if let Some(ip) = transport => {
            (Some(ip), Some(ip.into()), connection_retention)
        }
        // A missing user IP uses the connection for SDK opt-in or legacy client platforms.
        (Err(Missing), Err(Missing))
            if let Some(ip) = transport
                && infer.allows_missing_user_ip_from_connection(config.platform) =>
        {
            (Some(ip), Some(ip.into()), connection_retention)
        }
        // The envelope IP can still supply a lookup when it cannot backfill the user.
        (Ok(ParsedIp::Auto) | Err(Missing), Err(Missing)) => (config.client_ip, None, ApplyRules),
    };
    let (backfill, hash_only_ip) = match ip_retention {
        ApplyRules => (backfill, None),
        HashOnly => (None, backfill),
    };
    let lookup_city = || config.city_lookup?.lookup(enrichment_ip?);
    match user.value_mut() {
        Some(user) => {
            if let Some(ip) = backfill {
                user.ip_address.set_value(Some(ip));
            }
            if user.geo.value().is_none() && !has_modifying_remark(&user.geo) {
                user.geo.set_value(lookup_city());
            }
        }
        slot @ None => {
            let geo = lookup_city();
            if backfill.is_some() || geo.is_some() {
                *slot = Some(User {
                    ip_address: backfill.into(),
                    geo: geo.into(),
                    ..Default::default()
                });
            }
        }
    }
    Ok(ResolvedClientIp {
        enrichment_ip,
        hash_only_ip,
    })
}

/// Normalizes the user's geographical information into [`Attributes`].
///
/// Does not modify the attributes if there is already user geo information present,
/// to preserve original values.
///
/// This uses [`CLIENT__ADDRESS`] or, when absent, [`USER__IP_ADDRESS`]. Run
/// [`crate::eap::normalize_client_address`] before [`normalize_user_geo`].
pub fn normalize_user_geo(
    attributes: &mut Annotated<Attributes>,
    lookup_city: impl FnOnce(IpAddr) -> Option<Geo>,
) {
    enrich_span_ip(attributes, Some(lookup_city), None);
}

/// Enrich missing City and ASN fields from the same eligible address.
pub fn enrich_span_city_and_asn(
    attributes: &mut Annotated<Attributes>,
    city_lookup: Option<&CityLookup>,
    asn_lookup: Option<&AsnLookup>,
) {
    enrich_span_ip(
        attributes,
        city_lookup.map(|db| move |ip| db.lookup(ip)),
        asn_lookup,
    );
}

fn enrich_span_ip(
    attributes: &mut Annotated<Attributes>,
    city_lookup: Option<impl FnOnce(IpAddr) -> Option<Geo>>,
    asn_lookup: Option<&AsnLookup>,
) {
    if (city_lookup.is_none() && asn_lookup.is_none()) || has_modifying_remark(attributes) {
        return;
    }
    let asn_lookup =
        asn_lookup.filter(|_| !blocks_asn_enrichment(attributes, |a, k| a.contains_key(k)));
    let Some(attributes) = attributes.value_mut() else {
        return;
    };
    let city_lookup = city_lookup.filter(|_| {
        ![
            USER__GEO__COUNTRY_CODE,
            USER__GEO__CITY,
            USER__GEO__SUBDIVISION,
            USER__GEO__REGION,
            USER__GEO__SUBREGION,
        ]
        .into_iter()
        .any(|key| attributes.contains_key(key))
    });
    if city_lookup.is_none() && asn_lookup.is_none() {
        return;
    }
    let Some(source @ Annotated(Some(attr), _)) = attributes
        .0
        .get(CLIENT__ADDRESS)
        .or_else(|| attributes.0.get(USER__IP_ADDRESS))
    else {
        return;
    };
    let value = &attr.value.value;
    if has_modifying_remark(source) || has_modifying_remark(value) {
        return;
    }
    let Some(ip) = value.as_str().and_then(|text| text.parse().ok()) else {
        return;
    };
    if let Some((number, org)) = asn_lookup.and_then(|db| db.lookup(ip)) {
        set_asn_fields(attributes, number, org);
    }
    if let Some(geo) = city_lookup.and_then(|lookup| lookup(ip)) {
        let subregion = geo
            .country_code
            .value()
            .and_then(|cc| Subregion::from_iso2(cc));

        attributes.insert(USER__GEO__COUNTRY_CODE, geo.country_code);
        attributes.insert(USER__GEO__CITY, geo.city);
        attributes.insert(USER__GEO__SUBDIVISION, geo.subdivision);
        attributes.insert(USER__GEO__REGION, geo.region);
        if let Some(subregion) = subregion {
            attributes.insert(USER__GEO__SUBREGION, (subregion as u8).to_string());
        }
    }
}

fn enrich_transaction_asn(
    event: &mut Event,
    ip: Option<IpAddr>,
    db: &AsnLookup,
    rules: ProjectPii<'_>,
) {
    let Some(ip) = ip else { return };
    // Resolve and scrub the shared attributes once, when a span needs them.
    let shared = LazyCell::new(|| {
        let (number, org) = db.lookup(ip)?;
        Some(scrubbed_span_fields(number, org, rules))
    });
    let inherit = |data: &mut Annotated<SpanData>| {
        if !blocks_asn_enrichment(data, SpanData::contains)
            && let Some(fields) = &*shared
        {
            let data = data.get_or_insert_with(SpanData::default);
            for (key, field) in ASN_KEYS.into_iter().zip(fields) {
                if field.value().is_some() || !field.meta().is_empty() {
                    data.other.insert(key.to_owned(), field.clone());
                }
            }
        }
    };
    if !blocks_asn_enrichment(&event.tags, |tags, k| tags.0.contains(k))
        && !blocks_asn_enrichment(&event.measurements, |m, k| m.contains_key(k))
        && let Ok(contexts) = field_value_mut(&mut event.contexts)
        && let Some(trace) = contexts.0.get_mut("trace")
        && let Ok(context) = field_value_mut(trace)
        && let Context::Trace(trace) = &mut context.0
    {
        inherit(&mut trace.data);
    }
    if let Ok(spans) = field_value_mut(&mut event.spans) {
        for span in spans.iter_mut().filter_map(|s| field_value_mut(s).ok()) {
            if !blocks_asn_enrichment(&span.measurements, |m, k| m.contains_key(k))
                && !blocks_asn_enrichment(&span.tags, |tags, k| tags.contains_key(k))
            {
                inherit(&mut span.data);
            }
        }
    }
}

/// A modified container or either existing ASN field blocks enrichment.
fn blocks_asn_enrichment<T>(field: &Annotated<T>, contains: impl Fn(&T, &str) -> bool) -> bool {
    has_modifying_remark(field)
        || field
            .value()
            .is_some_and(|value| ASN_KEYS.into_iter().any(|key| contains(value, key)))
}

fn set_asn_fields(fields: &mut Attributes, number: u32, organization: Option<&str>) {
    fields.insert(CLIENT__AS__NUMBER, i64::from(number));
    if let Some(org) = organization {
        fields.insert(CLIENT__AS__ORGANIZATION, org);
    }
}

/// Scrub the generated values in [`ASN_KEYS`] order before writing them to the transaction.
fn scrubbed_span_fields(
    number: u32,
    organization: Option<&str>,
    rules: ProjectPii<'_>,
) -> [Annotated<Value>; 2] {
    if rules.is_empty() {
        return [
            Annotated::new(Value::I64(i64::from(number))),
            organization.map(Value::from).into(),
        ];
    }

    let mut fields = Attributes::new();
    set_asn_fields(&mut fields, number, organization);
    let mut span = Annotated::new(SpanV2 {
        attributes: fields.into(),
        ..Default::default()
    });
    if relay_pii::eap::scrub(ValueType::Span, &mut span, rules.advanced, rules.legacy).is_err() {
        return Default::default();
    }

    let Annotated(attributes, meta): Annotated<Attributes> = span.and_then(|span| span.attributes);
    if let Some(mut attributes) = attributes {
        return ASN_KEYS.map(|key| {
            attributes
                .0
                .remove(key)
                .unwrap_or_default()
                .and_then(|a| a.value.value)
        });
    }

    // The temporary parent is absent from the forwarded transaction. Preserve its removal
    // on each field it contained so a later normalizer cannot generate the ASN again.
    let organization_meta = organization.map(|_| meta.clone()).unwrap_or_default();
    [Annotated(None, meta), Annotated(None, organization_meta)]
}

#[cfg(test)]
mod tests {
    use relay_event_schema::processor::{ProcessingState, process_value};
    use relay_pii::{PiiConfig, PiiProcessor};
    use relay_protocol::Remark;
    use serde_json::json;

    use super::*;

    #[test]
    fn test_transaction_asn_preserves_attribute_removal_across_hops() {
        let db = AsnLookup::open("../tests/fixtures/GeoLite2-ASN-Test.mmdb").unwrap();
        let ip = Some("89.160.20.112".parse().unwrap());
        let rules: PiiConfig = serde_json::from_value(json!({
            "applications": {"$span.attributes": ["@anything:remove"]}
        }))
        .unwrap();
        let mut event = Annotated::<Event>::from_json(
            r#"{"type":"transaction","contexts":{"trace":{"data":{"http.request.method":"GET"}}},"spans":[{"data":{"http.request.method":"POST"}}]}"#,
        )
        .unwrap();
        enrich_transaction_asn(
            event.value_mut().as_mut().unwrap(),
            ip,
            &db,
            ProjectPii {
                advanced: Some(&rules),
                legacy: None,
            },
        );

        let wire = event.to_json().unwrap();
        let payload: serde_json::Value = serde_json::from_str(&wire).unwrap();
        for (path, method) in [("/contexts/trace/data", "GET"), ("/spans/0/data", "POST")] {
            let data = payload.pointer(path).unwrap();
            let meta = payload.pointer(&format!("/_meta{path}")).unwrap();
            assert_eq!(data["http.request.method"], method);
            for key in ASN_KEYS {
                assert!(data[key].is_null());
                assert_eq!(meta[key][""]["rem"], json!([["@anything:remove", "x"]]));
            }
        }

        // A second normalizer only has the forwarded event and its own rules.
        let mut forwarded = Annotated::<Event>::from_json(&wire).unwrap();
        enrich_transaction_asn(
            forwarded.value_mut().as_mut().unwrap(),
            ip,
            &db,
            ProjectPii::default(),
        );
        assert_eq!(forwarded.to_json().unwrap(), wire);
    }

    #[test]
    fn test_span_ip_source_eligibility() {
        let city_lookup =
            CityLookup::open("../tests/fixtures/GeoIP2-Enterprise-Test.mmdb").unwrap();
        let asn_lookup = AsnLookup::open("../tests/fixtures/GeoLite2-ASN-Test.mmdb").unwrap();
        let mut source = Attributes::new();
        source.insert(USER__IP_ADDRESS, "89.160.20.112");
        let mut user_only = Annotated::new(source.clone());
        enrich_span_city_and_asn(&mut user_only, Some(&city_lookup), Some(&asn_lookup));
        assert!(user_only.value().unwrap().contains_key(USER__GEO__CITY));
        let mut city_only = Annotated::new(source.clone());
        enrich_span_city_and_asn(&mut city_only, Some(&city_lookup), None);
        assert!(city_only.value().unwrap().contains_key(USER__GEO__CITY));
        assert!(user_only.value().unwrap().contains_key(CLIENT__AS__NUMBER));

        // A redacted client address blocks both lookups, including fallback to the user IP.
        source.insert(CLIENT__ADDRESS, "2600::1");
        source
            .get_annotated_value_mut(CLIENT__ADDRESS)
            .unwrap()
            .meta_mut()
            .add_remark(Remark::new(RemarkType::Substituted, "test"));
        let mut attrs = Annotated::new(source);
        enrich_span_city_and_asn(&mut attrs, Some(&city_lookup), Some(&asn_lookup));
        assert!(!attrs.value().unwrap().contains_key(CLIENT__AS__NUMBER));
        assert!(!attrs.value().unwrap().contains_key(USER__GEO__CITY));
    }

    #[test]
    fn test_event_ip_sources_without_connection() {
        // An HTTP integration test always has at least the loopback peer.
        let config = NormalizationConfig {
            infer_ip_address: true,
            ..Default::default()
        };
        for user in [None, Some("192.0.2.1")] {
            for remote in [None, Some("192.0.2.2")] {
                let payload = json!({
                    "platform": "javascript",
                    "user": {"ip_address": user}, "request": {"env": {"REMOTE_ADDR": remote}},
                });
                let mut event = Annotated::<Event>::from_json(&payload.to_string())
                    .unwrap()
                    .into_value()
                    .unwrap();
                process_event_ip(&mut event, &config, Default::default()).unwrap();
                assert_eq!(
                    event.user.value().and_then(|u| u.ip_address.as_str()),
                    user.or(remote),
                    "{payload}"
                );
            }
        }
    }

    #[test]
    fn test_transport_fallback_with_upstream_redaction() {
        let db = CityLookup::open("../tests/fixtures/GeoIP2-Enterprise-Test.mmdb").unwrap();
        let asn = AsnLookup::open("../tests/fixtures/GeoLite2-ASN-Test.mmdb").unwrap();
        let config = NormalizationConfig {
            client_ip: Some("89.160.20.112".parse().unwrap()),
            infer_ip_address: true,
            city_lookup: Some(&db),
            asn_lookup: Some(&asn),
            ..Default::default()
        };
        for selector in ["$request.env", "$request.env.REMOTE_ADDR"] {
            let rules: PiiConfig = serde_json::from_value(json!({
                "applications": { (selector): ["@anything:remove"] }
            }))
            .unwrap();
            let mut event = Annotated::<Event>::from_json(
                r#"{"platform":"javascript","request":{"env":{"REMOTE_ADDR":"2600::1"}}}"#,
            )
            .unwrap();
            process_value(
                &mut event,
                &mut PiiProcessor::new(rules.compiled()),
                ProcessingState::root(),
            )
            .unwrap();
            let mut event = event.into_value().unwrap();
            process_event_ip(&mut event, &config, Default::default()).unwrap();
            assert_eq!(
                event.user.value().and_then(|u| u.ip_address.as_str()),
                None,
                "{selector}"
            );
            assert!(
                event.user.value().and_then(|u| u.geo.value()).is_none(),
                "{selector}"
            );
            assert_eq!(
                event.tags.value().and_then(|t| t.get(CLIENT__AS__NUMBER)),
                None,
                "{selector}"
            );
        }
    }

    #[test]
    fn test_has_modifying_remark() {
        let mut field = Annotated::<String>::empty();
        field
            .meta_mut()
            .add_remark(Remark::new(RemarkType::Annotated, "note"));
        assert!(!has_modifying_remark(&field));
        for ty in [
            RemarkType::Removed,
            RemarkType::Substituted,
            RemarkType::Masked,
            RemarkType::Pseudonymized,
            RemarkType::Encrypted,
        ] {
            let mut field = field.clone();
            field.meta_mut().add_remark(Remark::new(ty, "rule"));
            assert!(has_modifying_remark(&field), "{ty:?}");
        }
    }

    #[test]
    fn test_ip_fallback_after_both_rule_sets() {
        let advanced = serde_json::from_value(json!({
            "applications": {"$user.ip_address": ["@ip:hash"]}
        }))
        .unwrap();
        let legacy = serde_json::from_value(json!({
            "applications": {
                "$user.email": ["@anything:remove"],
                "$user.ip_address": ["@anything:remove"]
            }
        }))
        .unwrap();
        let rules = ProjectPii {
            advanced: Some(&advanced),
            legacy: Some(&legacy),
        };
        let mut event = Annotated::<Event>::from_json(
            r#"{"user":{"email":"sdk@example.org","ip_address":"127.0.0.1"}}"#,
        )
        .unwrap()
        .into_value()
        .unwrap();
        let resolved =
            process_event_ip(&mut event, &NormalizationConfig::default(), rules).unwrap();
        assert_eq!(
            event.user.value().unwrap().email.as_str(),
            Some("sdk@example.org")
        );
        resolved.scrub_user(&mut event.user, rules).unwrap();
        let user = event.user.value().unwrap();
        assert!(user.email.value().is_none());
        assert!(user.ip_address.value().is_none());
        assert_eq!(
            user.id.as_str(),
            Some("AE12FE3B5F129B5CC4CDD2B136B7B7947C4D2741")
        );
    }
}

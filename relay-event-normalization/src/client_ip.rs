//! Client IP invariants:
//!
//! Transaction spans share the event's City and ASN lookups. Child addresses
//! (`client.address`, `user.ip_address`) stay unresolved. SDK-supplied ASN stays on its span.
//!
//! ## Envelope item coverage
//!
//! ASN lookup requires `projects:relay-client-asn-lookup` and a local ASN database.
//!
//! | Payload | IP source | Derived ASN |
//! | --- | --- | --- |
//! | Raw CSP report | Connection at ingestion | Event tags after conversion |
//! | Errors, messages, classified CSP, feedback v2 | Event IP | Event tags |
//! | Transaction | Event IP | `contexts.trace.data` and `spans[i].data` |
//! | Standalone span | Span address | Span attributes |
//! | Replay event | Event IP | Replay tags |
//! | Logs, trace metrics | Address attributes, no lookup | None |
//! | Sessions and aggregates | `attrs.ip_address` marker, no lookup | None |
//! | Other items | No lookup | None |
//!
//! Raw CSP reports have no user. Converted `security` items can carry a user IP.
//! Crash attachments can produce errors. Legacy user reports have no IP field.
//!
//! ## Event and replay IP resolution
//!
//! - Keep a concrete `user.ip_address`. When backfilling, CSP prefers the connection IP
//!   and other events prefer `REMOTE_ADDR`. Resolve request `{{auto}}` independently.
//! - An explicit user `{{auto}}` permits connection backfill when inference is enabled.
//!   With no user IP, connection backfill requires SDK opt-in or legacy JavaScript, Cocoa, or ObjC.
//! - SDK `infer_ip: "never"` disables user IP backfill but still permits connection IP lookups.
//! - An upstream redaction blocks fallback to the transport IP.
//!
//! ## City and ASN
//!
//! - City and ASN use the IP before local scrubbing, even if IP storage is disabled.
//! - Skip City lookup when `user.geo` is supplied or marked as modified.
//! - Skip ASN enrichment at any destination where either field is supplied or marked as modified.
//!   Honor destination PII rules.
//! - With the default normalization level, a processing Relay skips City and ASN on events
//!   already fully normalized by a trusted Relay.
//!
//! City lookup with IP storage disabled: <https://github.com/getsentry/relay/pull/4586>.
//!
//! ## Span enrichment
//!
//! - Legacy standalone spans infer missing `client.address`. Span containers
//!   require version 2 with `infer_ip: "auto"` for missing-address inference.
//! - Explicit `{{auto}}` markers on either address request the connection IP,
//!   even with `infer_ip: "never"`.
//! - After inference, prefer `client.address` over `user.ip_address`. Only IP
//!   literals qualify. A hostname, socket name, or modified address blocks fallback.
//! - Transactions enrich and scrub ASN independently in `contexts.trace.data` and `spans[i].data`.
//!   Extraction skips a second PII pass even with `projects:discard-transaction`.
//!   See <https://github.com/getsentry/relay/pull/6112>.
//! - Standalone V1 spans convert to V2 before enrichment. V2 PII rules run afterward.

use std::net::IpAddr;

use relay_conventions::attributes::{
    CLIENT__ADDRESS, CLIENT__AS__NUMBER, CLIENT__AS__ORGANIZATION, USER__GEO__CITY,
    USER__GEO__COUNTRY_CODE, USER__GEO__REGION, USER__GEO__SUBDIVISION, USER__GEO__SUBREGION,
    USER__IP_ADDRESS,
};
use relay_event_schema::protocol::{
    Attributes, AutoInferSetting, ClientSdkInfo, Context, Event, EventType, IpAddr as ProtocolIp,
    ParsedIp, Request, SpanData, Tags, User,
};
use relay_protocol::{Annotated, RemarkType, Value};

use self::Unavailable::{MarkedModified, Missing};
use crate::span::country_subregion::Subregion;
use crate::{AsnLookup, CityLookup, NormalizationConfig};

const GEO_KEYS: [&str; 5] = [
    USER__GEO__COUNTRY_CODE,
    USER__GEO__CITY,
    USER__GEO__SUBDIVISION,
    USER__GEO__REGION,
    USER__GEO__SUBREGION,
];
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

/// Returns a present value when its remarks permit using it as a source.
fn value_without_modifying_remark<T>(field: &Annotated<T>) -> Option<&T> {
    field.value().filter(|_| !has_modifying_remark(field))
}

/// Resolves the event IP before independent City and ASN lookups.
pub fn process_event_ip(event: &mut Event, config: &NormalizationConfig<'_>) {
    let resolved = process_user_ip(
        &mut event.request,
        &mut event.user,
        ClientIpConfig {
            platform: event.platform.as_str(),
            sdk: event.client_sdk.value(),
            client_ip: config.client_ip,
            infer_ip_address: config.infer_ip_address,
            security_report: event.csp.value().is_some(),
        },
    );
    if let Some(ip) = resolved {
        enrich_user_geo(&mut event.user, ip, config.city_lookup);
        enrich_event_asn(event, ip, config.asn_lookup);
    }
}

/// Fills missing `user.geo` without creating a user on a City lookup miss.
pub fn enrich_user_geo(user: &mut Annotated<User>, ip: IpAddr, lookup: Option<&CityLookup>) {
    let Some(db) = lookup else {
        return;
    };
    if let Some(user) = user.value()
        && (user.geo.value().is_some() || has_modifying_remark(&user.geo))
    {
        return;
    }
    if let Some(geo) = db.lookup(ip) {
        user.get_or_insert_with(User::default)
            .geo
            .set_value(Some(geo));
    }
}

/// Fills missing ASN tags on events and replays.
pub fn enrich_asn_tags(tags: &mut Annotated<Tags>, ip: IpAddr, lookup: Option<&AsnLookup>) {
    if let Some(db) = lookup
        && !blocks_asn_enrichment(tags, |tags, k| tags.0.contains(k))
        && let Some((number, org)) = db.lookup(ip)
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
#[derive(Debug)]
pub struct ClientIpConfig<'a> {
    pub platform: Option<&'a str>,
    pub sdk: Option<&'a ClientSdkInfo>,
    pub client_ip: Option<IpAddr>,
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

/// Updates the request payload's marker and reads a concrete address only when needed for fallback.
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

/// Normalize request and user addresses and return the IP eligible for lookup.
/// The connection can supply a lookup even when user IP storage is disabled.
pub fn process_user_ip(
    request: &mut Annotated<Request>,
    user: &mut Annotated<User>,
    config: ClientIpConfig<'_>,
) -> Option<IpAddr> {
    let infer = infer_ip_setting(config.sdk);
    let allow_backfill = match infer {
        AutoInferSetting::Never => false,
        AutoInferSetting::Auto | AutoInferSetting::Legacy => true,
    };
    let transport = config
        .client_ip
        .filter(|_| allow_backfill && config.infer_ip_address);
    let supplied = field_value_mut(user).and_then(|user| {
        let ip = field_value_mut(&mut user.ip_address)?.parsed();
        match ip {
            ParsedIp::Auto => user.ip_address.set_value(None),
            ParsedIp::Address(_) | ParsedIp::Replacement => {}
        }
        Ok(ip)
    });
    let csp_connection = transport.filter(|_| config.security_report);
    let use_request = match supplied {
        Ok(ParsedIp::Auto) | Err(Missing) => allow_backfill && csp_connection.is_none(),
        Ok(ParsedIp::Address(_) | ParsedIp::Replacement) | Err(MarkedModified) => false,
    };
    let remote = normalize_request_ip(request, transport, use_request);
    let backfill = match (supplied, remote) {
        // Keep a concrete user IP, including one supplied by an upstream Relay.
        (Ok(ParsedIp::Address(ip)), _) => return Some(ip),
        (Ok(ParsedIp::Replacement) | Err(MarkedModified), _) => return None,

        // Use the browser connection for CSP reports without a user IP.
        (_, _) if let Some(ip) = csp_connection => ProtocolIp::from(ip),
        (_, Err(MarkedModified)) => return None,
        // A server SDK's REMOTE_ADDR takes precedence over its connection IP.
        (_, Ok(ip)) => ip,
        // Infer the user IP for an explicit `{{auto}}` or SDK opt-in. Some legacy
        // SDKs also treat a missing IP as `{{auto}}`.
        (Ok(ParsedIp::Auto), Err(Missing)) if let Some(ip) = transport => ip.into(),
        (Err(Missing), Err(Missing))
            if let Some(ip) = transport
                && infer.allows_missing_user_ip_from_connection(config.platform) =>
        {
            ip.into()
        }
        (Ok(ParsedIp::Auto) | Err(Missing), Err(Missing)) => return config.client_ip,
    };
    match backfill.parsed() {
        ParsedIp::Address(ip) => {
            user.get_or_insert_with(User::default)
                .ip_address
                .set_value(Some(backfill));
            Some(ip)
        }
        ParsedIp::Auto | ParsedIp::Replacement => None,
    }
}

/// A present but invalid or redacted client address blocks fallback to the user IP.
fn span_ip(attributes: &Attributes) -> Option<IpAddr> {
    let source = attributes
        .0
        .get(CLIENT__ADDRESS)
        .or_else(|| attributes.0.get(USER__IP_ADDRESS))?;
    let attr = value_without_modifying_remark(source)?;
    let value = value_without_modifying_remark(&attr.value.value)?;
    value.as_str()?.parse().ok()
}

/// Enriches City and ASN independently from the span's normalized address.
/// Run [`crate::eap::normalize_client_address`] first.
pub fn enrich_span_city_and_asn(
    attributes: &mut Annotated<Attributes>,
    city_lookup: Option<&CityLookup>,
    asn_lookup: Option<&AsnLookup>,
) {
    let Ok(attributes) = field_value_mut(attributes) else {
        return;
    };

    let has_key = |key| attributes.contains_key(key);
    let city_lookup = city_lookup.filter(|_| !GEO_KEYS.into_iter().any(has_key));
    let asn_lookup = asn_lookup.filter(|_| !ASN_KEYS.into_iter().any(has_key));
    if city_lookup.is_none() && asn_lookup.is_none() {
        return;
    }
    let Some(ip) = span_ip(attributes) else {
        return;
    };

    if let Some(geo) = city_lookup.and_then(|db| db.lookup(ip)) {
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

    if let Some((number, org)) = asn_lookup.and_then(|db| db.lookup(ip)) {
        attributes.insert(CLIENT__AS__NUMBER, i64::from(number));
        if let Some(org) = org {
            attributes.insert(CLIENT__AS__ORGANIZATION, org);
        }
    }
}

fn enrich_event_asn(event: &mut Event, ip: IpAddr, lookup: Option<&AsnLookup>) {
    if event.ty.value() != Some(&EventType::Transaction) {
        return enrich_asn_tags(&mut event.tags, ip, lookup);
    }

    let Some((number, organization)) = lookup.and_then(|db| db.lookup(ip)) else {
        return;
    };
    let inherit = |data: &mut Annotated<SpanData>| {
        if !blocks_asn_enrichment(data, SpanData::contains) {
            let data = data.get_or_insert_with(SpanData::default);
            data.insert_value(CLIENT__AS__NUMBER, i64::from(number));
            if let Some(organization) = organization {
                data.insert_value(CLIENT__AS__ORGANIZATION, organization.to_owned());
            }
        }
    };
    if let Ok(contexts) = field_value_mut(&mut event.contexts)
        && let Some(trace) = contexts.0.get_mut("trace")
        && let Ok(context) = field_value_mut(trace)
        && let Context::Trace(trace) = &mut context.0
    {
        inherit(&mut trace.data);
    }
    if let Ok(spans) = field_value_mut(&mut event.spans) {
        for span in spans.iter_mut().filter_map(|s| field_value_mut(s).ok()) {
            inherit(&mut span.data);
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

#[cfg(test)]
mod tests {
    use relay_protocol::Remark;
    use serde_json::json;

    use super::*;

    fn city_db() -> CityLookup {
        CityLookup::open("../tests/fixtures/GeoIP2-Enterprise-Test.mmdb").unwrap()
    }

    fn asn_db() -> AsnLookup {
        AsnLookup::open("../tests/fixtures/GeoLite2-ASN-Test.mmdb").unwrap()
    }

    #[test]
    fn test_enrich_span_city_and_asn_from_user_ip() {
        let mut expected = Attributes::new();
        expected.insert(USER__IP_ADDRESS, "89.160.20.112");
        let mut attrs = Annotated::new(expected.clone());

        enrich_span_city_and_asn(&mut attrs, Some(&city_db()), Some(&asn_db()));

        expected.insert(USER__GEO__COUNTRY_CODE, "SE");
        expected.insert(USER__GEO__CITY, "Linköping");
        expected.insert(USER__GEO__REGION, "Sweden");
        expected.insert(USER__GEO__SUBDIVISION, "Östergötland County");
        expected.insert(USER__GEO__SUBREGION, "154");
        expected.insert(CLIENT__AS__NUMBER, 29518_i64);
        expected.insert(CLIENT__AS__ORGANIZATION, "Bredband2 AB");
        assert_eq!(attrs, Annotated::new(expected));
    }

    #[test]
    fn test_enrich_span_city_with_scrubbed_email() {
        let mut attrs = Annotated::from_json(
            r#"{
                "client.address": {"type": "string", "value": "89.160.20.112"},
                "user.email": {"type": "string", "value": "[email]"},
                "_meta": {"user.email": {"value": {"": {"rem": [["@email", "s", 0, 7]]}}}}
            }"#,
        )
        .unwrap();

        enrich_span_city_and_asn(&mut attrs, Some(&city_db()), None);

        let city = attrs.value().unwrap().get_value(USER__GEO__CITY).unwrap();
        assert_eq!(city.as_str(), Some("Linköping"));
    }

    #[test]
    fn test_enrich_span_preserves_supplied_geo() {
        let city = city_db();
        let asn = asn_db();
        for key in GEO_KEYS {
            let mut expected = Attributes::new();
            expected.insert(CLIENT__ADDRESS, "89.160.20.112");
            expected.insert(key, "supplied");
            let mut attrs = Annotated::new(expected.clone());

            enrich_span_city_and_asn(&mut attrs, Some(&city), Some(&asn));

            expected.insert(CLIENT__AS__NUMBER, 29518_i64);
            expected.insert(CLIENT__AS__ORGANIZATION, "Bredband2 AB");
            assert_eq!(attrs, Annotated::new(expected), "{key}");
        }
    }

    #[test]
    fn test_enrich_span_skips_scrubbed_client_address() {
        let mut source = Attributes::new();
        source.insert(USER__IP_ADDRESS, "89.160.20.112");
        source.insert(CLIENT__ADDRESS, "216.160.83.56");
        source
            .get_annotated_value_mut(CLIENT__ADDRESS)
            .unwrap()
            .meta_mut()
            .add_remark(Remark::new(RemarkType::Substituted, "test"));
        let mut attrs = Annotated::new(source.clone());

        // A substitution blocks both the client address and fallback to the user IP.
        enrich_span_city_and_asn(&mut attrs, Some(&city_db()), Some(&asn_db()));
        assert_eq!(attrs, Annotated::new(source));
    }

    #[test]
    fn test_process_event_ip_without_connection() {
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
                process_event_ip(&mut event, &config);
                assert_eq!(
                    event.user.value().and_then(|u| u.ip_address.as_str()),
                    user.or(remote),
                    "{payload}"
                );
            }
        }
    }

    #[test]
    fn test_process_event_ip_asn_without_user() {
        let config = NormalizationConfig {
            // Only the ASN fixture has a record for this connection IP.
            client_ip: Some("1.0.0.1".parse().unwrap()),
            infer_ip_address: false,
            city_lookup: Some(&city_db()),
            asn_lookup: Some(&asn_db()),
            ..Default::default()
        };
        let mut event = Event::default();
        process_event_ip(&mut event, &config);

        assert!(event.user.value().is_none());
        assert_eq!(
            event.tags.value().unwrap().get(CLIENT__AS__NUMBER),
            Some("15169")
        );
    }

    #[test]
    fn test_process_event_ip_upstream_redaction() {
        let config = NormalizationConfig {
            client_ip: Some("89.160.20.112".parse().unwrap()),
            infer_ip_address: true,
            city_lookup: Some(&city_db()),
            asn_lookup: Some(&asn_db()),
            ..Default::default()
        };
        // A forwarding Relay can redact either the field or the whole environment.
        for selector in ["env", "REMOTE_ADDR"] {
            let removed = json!({"": {"rem": [["@anything:remove", "x"]]}});
            let env = if selector == "env" {
                removed
            } else {
                json!({"REMOTE_ADDR": removed})
            };
            let payload = json!({
                "platform": "javascript",
                "request": {"env": {"REMOTE_ADDR": null}},
                "_meta": {"request": {"env": env}},
            });
            let mut event = Annotated::<Event>::from_json(&payload.to_string())
                .unwrap()
                .into_value()
                .unwrap();
            process_event_ip(&mut event, &config);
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
}

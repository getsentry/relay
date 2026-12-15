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
//! | Transaction segment and embedded children | Event IP | Span attributes |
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
//! - City and opt-in ASN may use an IP even when storage is disabled or scrubbing removes it.
//!   If `REMOTE_ADDR` is the only source and is scrubbed, keep eligible enrichment
//!   without copying the IP to the user or deriving a user ID from it.
//! - Skip City lookup when `user.geo` is supplied or marked as modified.
//! - Skip ASN enrichment at any destination where either field is supplied or marked as modified.
//!   Honor destination PII rules.
//! - With the default normalization level, a processing Relay skips City and ASN on events
//!   already fully normalized by a trusted Relay.
//!
//! City lookup with IP storage disabled: <https://github.com/getsentry/relay/pull/4586>.
//!
//! ## User identity
//!
//! - Inbound filters and transaction sampling read the normalized user before user PII
//!   rules run. Embedded spans inherit the scrubbed identity and City fields.
//! - Never use masked or replaced values as span identities, even when scrubbing
//!   happens after derivation. Shared placeholders such as `ip:[ip]` and
//!   `email:[email]` collapse distinct users into one. Keep hashes.
//! - IP validation discards hashes. To keep affected-user counts accurate, move the hash
//!   to `user.id` when no other identifier survives. See <https://github.com/getsentry/relay/pull/692>.
//! - Only a hash of the entire IP qualifies. Prefer the advanced hash even if legacy
//!   rules later remove the IP. The ID must be empty and unmarked before and after
//!   scrubbing. A usable email or username takes precedence, including a hash.
//!   Empty strings, masks and fixed replacements do not identify a user.
//! - Apply `user.id` rules to the fallback and mark `user.ip_address` as removed.
//!   Discard connection IPs admitted only for hashing.
//! - A fallback ID yields `id:<hash>` on transaction spans. A hashed standalone
//!   `user.ip_address` yields `ip:<hash>`.
//!
//! ## Span enrichment
//!
//! - Legacy standalone spans infer missing `client.address`. Span containers
//!   require version 2 with `infer_ip: "auto"` for missing-address inference.
//! - Explicit `{{auto}}` markers on either address request the connection IP,
//!   even with `infer_ip: "never"`.
//! - After inference, prefer `client.address` over `user.ip_address`. Only IP
//!   literals qualify. A hostname, socket name, or modified address blocks fallback.
//! - Transaction PII rules scrub `contexts.trace.data` and `spans[i].data` independently.
//!   Conversion to V2 skips a second PII pass. See <https://github.com/getsentry/relay/pull/6112>.
//! - Standalone V1 spans convert to V2 before enrichment. V2 PII rules run afterward.

use std::net::IpAddr;

use relay_conventions::attributes::{
    CLIENT__ADDRESS, CLIENT__AS__NUMBER, CLIENT__AS__ORGANIZATION, USER__GEO__CITY,
    USER__GEO__COUNTRY_CODE, USER__GEO__REGION, USER__GEO__SUBDIVISION, USER__GEO__SUBREGION,
    USER__IP_ADDRESS,
};
use relay_event_schema::processor::{ProcessingAction, ProcessingResult};
use relay_event_schema::protocol::{
    Attributes, AutoInferSetting, ClientSdkInfo, Context, Event, EventType, IpAddr as ProtocolIp,
    ParsedIp, Request, SpanData, Tags, User,
};
use relay_pii::ProjectPiiProcessor;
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
pub fn value_without_modifying_remark<T>(field: &Annotated<T>) -> Option<&T> {
    field.value().filter(|_| !has_modifying_remark(field))
}

/// Result of resolving an IP before inbound filtering.
#[derive(Debug, Default)]
pub struct ResolvedClientIp {
    enrichment_ip: Option<IpAddr>,
    // A transport IP admitted only for hashing must never become a filterable user field.
    hash_only_ip: Option<IpAddr>,
}

impl ResolvedClientIp {
    /// Address eligible for City and ASN lookup.
    pub fn enrichment_ip(&self) -> Option<IpAddr> {
        self.enrichment_ip
    }

    /// Applies user PII after inbound filtering and before deriving span tags.
    pub fn scrub_user(
        self,
        user: &mut Annotated<User>,
        rules: ProjectPiiProcessor<'_>,
    ) -> ProcessingResult {
        if let Some(ip) = self.hash_only_ip {
            let user = user.get_or_insert_with(User::default);
            user.ip_address.set_value(Some(ip.into()));
            let result = rules.scrub_event_user(user);
            user.ip_address.set_value(None);
            return result;
        }
        if let Some(user) = user.value_mut() {
            rules.scrub_event_user(user)?;
        }
        Ok(())
    }
}

/// Resolves the client IP once for independent City and ASN lookups.
pub fn process_event_ip(
    event: &mut Event,
    config: &NormalizationConfig<'_>,
    rules: ProjectPiiProcessor<'_>,
) -> Result<ResolvedClientIp, ProcessingAction> {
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
        rules,
    )?;
    if let Some(ip) = resolved.enrichment_ip() {
        enrich_user_geo(&mut event.user, ip, config.city_lookup);
        enrich_event_asn(event, ip, config.asn_lookup);
    }
    Ok(resolved)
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

/// Normalizes the request and user IPs.
///
/// Returns the address for City and ASN lookups and any IP reserved for hashing after filtering.
pub fn process_user_ip(
    request: &mut Annotated<Request>,
    user: &mut Annotated<User>,
    config: ClientIpConfig<'_>,
    rules: ProjectPiiProcessor<'_>,
) -> Result<ResolvedClientIp, ProcessingAction> {
    let infer = infer_ip_setting(config.sdk);
    let allow_backfill = match infer {
        AutoInferSetting::Never => false,
        AutoInferSetting::Auto | AutoInferSetting::Legacy => true,
    };
    let transport = config
        .client_ip
        .filter(|_| allow_backfill && (config.infer_ip_address || rules.has_advanced_rules()));
    let supplied = field_value_mut(user).and_then(|user| {
        let ip = field_value_mut(&mut user.ip_address)?.parsed();
        match ip {
            ParsedIp::Auto => user.ip_address.set_value(None),
            ParsedIp::Address(_) | ParsedIp::Replacement => {}
        }
        Ok(ip)
    });
    let csp_connection = transport.filter(|_| config.security_report && config.infer_ip_address);
    let use_request = match supplied {
        Ok(ParsedIp::Auto) | Err(Missing) => allow_backfill && csp_connection.is_none(),
        Ok(ParsedIp::Address(_) | ParsedIp::Replacement) | Err(MarkedModified) => false,
    };
    let remote = normalize_request_ip(request, transport, use_request);
    rules.scrub_request_env(request)?;

    let from_connection = |ip: IpAddr| {
        if config.infer_ip_address {
            (Some(ip), Some(ProtocolIp::from(ip)), None)
        } else {
            (Some(ip), None, Some(ip))
        }
    };
    let (enrichment_ip, backfill, hash_only_ip) = match (supplied, remote) {
        // Keep a concrete event IP, including one filled by an upstream Relay.
        (Ok(ParsedIp::Address(ip)), _) => (Some(ip), None, None),
        // A replacement value or a modifying remark blocks lookup and fallback.
        (Ok(ParsedIp::Replacement) | Err(MarkedModified), _) => (None, None, None),

        // A browser report without a user IP uses the connection for backfill.
        (_, _) if let Some(ip) = csp_connection => from_connection(ip),
        // A modifying remark on the request, environment, or address blocks connection fallback.
        (_, Err(MarkedModified)) => (None, None, None),
        // Look up the original request IP. Copy it to the user only if it survives request PII.
        (_, Ok(ip)) => match ip.parsed() {
            ParsedIp::Address(address) => {
                let survives = request
                    .value()
                    .and_then(|r| r.env.value()?.get("REMOTE_ADDR"))
                    .and_then(value_without_modifying_remark)
                    .and_then(Value::as_str)
                    .is_some();
                (Some(address), survives.then_some(ip), None)
            }
            ParsedIp::Auto | ParsedIp::Replacement => (None, None, None),
        },

        // With inference enabled, an explicit `{{auto}}` requests the connection IP on any platform.
        (Ok(ParsedIp::Auto), Err(Missing)) if let Some(ip) = transport => from_connection(ip),
        // A missing user IP uses the connection when the SDK sets `infer_ip` to `"auto"`.
        // Legacy SDKs use REMOTE_ADDR when available. JavaScript, Cocoa and ObjC
        // also treat a missing user IP as `{{auto}}`.
        (Err(Missing), Err(Missing))
            if let Some(ip) = transport
                && infer.allows_missing_user_ip_from_connection(config.platform) =>
        {
            from_connection(ip)
        }
        // The envelope IP can still supply a lookup when it cannot backfill the user.
        (Ok(ParsedIp::Auto) | Err(Missing), Err(Missing)) => (config.client_ip, None, None),
    };
    if let Some(ip) = backfill {
        user.get_or_insert_with(User::default)
            .ip_address
            .set_value(Some(ip));
    }
    Ok(ResolvedClientIp {
        enrichment_ip,
        hash_only_ip,
    })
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

#[cfg(test)]
mod tests {
    use relay_event_schema::processor::{ProcessingState, process_value};
    use relay_pii::{PiiConfig, PiiProcessor};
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
        process_event_ip(&mut event, &config, Default::default()).unwrap();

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
    fn test_hash_only_ip_is_hidden_before_and_after_scrubbing() {
        let config = NormalizationConfig {
            client_ip: Some("192.0.2.1".parse().unwrap()),
            infer_ip_address: false,
            ..Default::default()
        };
        // Isolate the retention policy from the legacy rule that also removes IPs.
        for (field, rule, expect_id) in [
            ("$user.ip_address", "@ip:hash", true),
            ("$user.email", "@email", false),
        ] {
            let advanced = serde_json::from_value(json!({
                "applications": {(field): [rule]}
            }))
            .unwrap();
            let rules = ProjectPiiProcessor::new(Some(&advanced), None);
            let mut event = Event {
                platform: Annotated::new("javascript".into()),
                ..Default::default()
            };

            let resolved = process_event_ip(&mut event, &config, rules).unwrap();
            assert_eq!(resolved.enrichment_ip(), config.client_ip);
            assert!(event.user.value().is_none());

            resolved.scrub_user(&mut event.user, rules).unwrap();
            let user = event.user.value().unwrap();
            assert!(user.ip_address.value().is_none());
            assert_eq!(user.id.value().is_some(), expect_id);
        }
    }

    #[test]
    fn test_scrub_user_ip_fallback_after_both_rule_sets() {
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
        let rules = ProjectPiiProcessor::new(Some(&advanced), Some(&legacy));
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

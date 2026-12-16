//! Client IP invariants:
//!
//! Embedded transaction spans inherit City from the event. Relay skips IP
//! resolution and lookup on each child's `client.address` and `user.ip_address`.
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
//! - SDK `infer_ip: "never"` disables user IP backfill. City may still
//!   use the connection IP.
//! - An upstream redaction blocks fallback. A later Relay must not substitute
//!   the transport IP for a scrubbed user or request address.
//!
//! ## City
//!
//! - Events and replay metadata apply request IP rules before backfilling the user.
//!   City may use an IP even when storage is disabled or scrubbing removes it.
//!   If `REMOTE_ADDR` is the only source and is scrubbed, keep eligible enrichment
//!   without copying the IP to the user or deriving a user ID from it.
//! - Skip City lookup when `user.geo` is supplied or marked as modified.
//! - With the default normalization level, a processing Relay skips City on events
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

use std::net::IpAddr;

use relay_conventions::attributes::{
    CLIENT__ADDRESS, USER__GEO__CITY, USER__GEO__COUNTRY_CODE, USER__GEO__REGION,
    USER__GEO__SUBDIVISION, USER__GEO__SUBREGION, USER__IP_ADDRESS,
};
use relay_event_schema::processor::{ProcessingAction, ProcessingResult};
use relay_event_schema::protocol::{
    Attributes, AutoInferSetting, ClientSdkInfo, Event, Geo, IpAddr as ProtocolIp, ParsedIp,
    Request, User,
};
use relay_pii::ProjectPiiProcessor;
use relay_protocol::{Annotated, RemarkType, Value};

use self::Unavailable::{MarkedModified, Missing};
use crate::span::country_subregion::Subregion;
use crate::{CityLookup, NormalizationConfig};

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
    // A transport IP admitted only for hashing must never become a filterable user field.
    hash_only_ip: Option<IpAddr>,
}

impl ResolvedClientIp {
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

/// Resolve the event's user IP and fill missing user geo.
pub fn process_event_ip(
    event: &mut Event,
    config: &NormalizationConfig<'_>,
    rules: ProjectPiiProcessor<'_>,
) -> Result<ResolvedClientIp, ProcessingAction> {
    process_user_ip_and_geo(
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
    )
}

/// Inputs used to resolve a user IP on events and replays.
#[derive(Debug)]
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

/// Normalizes the request and user IPs and fills missing `user.geo` from the City database.
/// Return any IP reserved for hashing after filtering.
pub fn process_user_ip_and_geo(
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
    Ok(ResolvedClientIp { hash_only_ip })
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
    if has_modifying_remark(attributes) {
        return;
    }
    let Some(attributes) = attributes.value_mut() else {
        return;
    };
    if [
        USER__GEO__COUNTRY_CODE,
        USER__GEO__CITY,
        USER__GEO__SUBDIVISION,
        USER__GEO__REGION,
        USER__GEO__SUBREGION,
    ]
    .into_iter()
    .any(|key| attributes.contains_key(key))
    {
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
    if let Some(geo) = lookup_city(ip) {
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

#[cfg(test)]
mod tests {
    use relay_event_schema::processor::{ProcessingState, process_value};
    use relay_pii::{PiiConfig, PiiProcessor};
    use relay_protocol::Remark;
    use serde_json::json;

    use super::*;

    #[test]
    fn test_normalize_user_geo_from_user_ip() {
        let city_lookup =
            CityLookup::open("../tests/fixtures/GeoIP2-Enterprise-Test.mmdb").unwrap();
        let mut source = Attributes::new();
        source.insert(USER__IP_ADDRESS, "89.160.20.112");
        let mut attrs = Annotated::new(source);
        normalize_user_geo(&mut attrs, |ip| city_lookup.lookup(ip));
        assert!(attrs.value().unwrap().contains_key(USER__GEO__CITY));
    }

    #[test]
    fn test_normalize_user_geo_skips_scrubbed_client_address() {
        let mut source = Attributes::new();
        source.insert(USER__IP_ADDRESS, "89.160.20.112");
        source.insert(CLIENT__ADDRESS, "216.160.83.56");
        source
            .get_annotated_value_mut(CLIENT__ADDRESS)
            .unwrap()
            .meta_mut()
            .add_remark(Remark::new(RemarkType::Substituted, "test"));
        let mut attrs = Annotated::new(source);

        // A substitution blocks both the client address and fallback to the user IP.
        normalize_user_geo(&mut attrs, |ip| panic!("unexpected City lookup for {ip}"));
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
    fn test_process_event_ip_upstream_redaction() {
        let db = CityLookup::open("../tests/fixtures/GeoIP2-Enterprise-Test.mmdb").unwrap();
        let config = NormalizationConfig {
            client_ip: Some("89.160.20.112".parse().unwrap()),
            infer_ip_address: true,
            city_lookup: Some(&db),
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

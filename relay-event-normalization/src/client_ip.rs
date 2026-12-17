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
//! - City may use an IP even when storage is disabled or scrubbing removes it.
//! - Skip City lookup when `user.geo` is supplied or marked as modified.
//! - With the default normalization level, a processing Relay skips City on events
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

use std::net::IpAddr;

use relay_conventions::attributes::{
    CLIENT__ADDRESS, USER__GEO__CITY, USER__GEO__COUNTRY_CODE, USER__GEO__REGION,
    USER__GEO__SUBDIVISION, USER__GEO__SUBREGION, USER__IP_ADDRESS,
};
use relay_event_schema::protocol::{
    Attributes, AutoInferSetting, ClientSdkInfo, Event, Geo, IpAddr as ProtocolIp, ParsedIp,
    Request, User,
};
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

/// Resolves the event IP before City lookup and user scrubbing.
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
    use relay_protocol::Remark;
    use serde_json::json;

    use super::*;

    fn city_db() -> CityLookup {
        CityLookup::open("../tests/fixtures/GeoIP2-Enterprise-Test.mmdb").unwrap()
    }

    #[test]
    fn test_normalize_user_geo_from_user_ip() {
        let city_lookup = city_db();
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
    fn test_process_event_ip_upstream_redaction() {
        let config = NormalizationConfig {
            client_ip: Some("89.160.20.112".parse().unwrap()),
            infer_ip_address: true,
            city_lookup: Some(&city_db()),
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

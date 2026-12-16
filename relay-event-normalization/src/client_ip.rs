//! Client IP invariants:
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
use relay_event_schema::protocol::{Attributes, Geo};
use relay_protocol::{Annotated, RemarkType};

use crate::span::country_subregion::Subregion;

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

    use super::*;
    use crate::CityLookup;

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

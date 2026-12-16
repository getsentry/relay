//! User identity handling shared by project scrubbing and direct PII callers.

use std::mem;

use relay_event_schema::processor::{
    ProcessFields, ProcessValue, ProcessingResult, ProcessingState,
};
use relay_event_schema::protocol::{IpAddr, ParsedIp, User, UserField};
use relay_protocol::{Annotated, Empty, Remark, RemarkType};

use crate::PiiProcessor;

/// IP validation discards hashes. Preserve a whole-IP hash as a fallback ID for
/// affected-user counts when no other identifier survives scrubbing.
/// See <https://github.com/getsentry/relay/pull/692>.
pub fn scrub<'a>(
    user: &mut User,
    state: &ProcessingState<'_>,
    first: &mut PiiProcessor<'a>,
    mut legacy: Option<PiiProcessor<'a>>,
) -> ProcessingResult {
    let mut processors = std::iter::once(&mut *first).chain(legacy.as_mut());
    loop {
        let Some(processor) = processors.next() else {
            return Ok(());
        };

        // Using the hash of `{{auto}}` or `[ip]` as an ID would group unrelated users.
        let can_promote = match user.ip_address.value().map(IpAddr::parsed) {
            // `is_empty` checks metadata too, so a removed ID stays removed.
            Some(ParsedIp::Address(_)) => user.id.is_empty(),
            Some(ParsedIp::Auto | ParsedIp::Replacement) | None => false,
        };
        if !can_promote {
            user.process_child_values(processor, state)?;
            continue;
        }

        // Visit the empty ID only if we populate it below.
        user.process_fields(processor, state, !UserField::Id)?;
        let Some(ip) = user.ip_address.value() else {
            continue;
        };
        match ip.parsed() {
            ParsedIp::Auto | ParsedIp::Address(_) => continue,
            ParsedIp::Replacement => {}
        }
        if user.ip_address.meta().is_fully_pseudonymized(ip.as_str()) {
            break;
        }
        if user_needs_id(user) {
            take_replaced_ip(user);
        }
    }

    // Legacy IP scrubbing removes `user.ip_address` even when it holds a hash.
    // Scrub email and username first to see if we need the hash as `user.id`.
    let mut remaining = processors.next();
    if let Some(processor) = remaining.as_deref_mut() {
        user.process_fields(processor, state, !(UserField::Id | UserField::IpAddress))?;
    }
    if user_needs_id(user) {
        user.id = take_replaced_ip(user).map_value(|ip| ip.into_inner().into());
        // Neither ruleset has seen the new ID yet.
        for processor in std::iter::once(first).chain(legacy.as_mut()) {
            user.process_fields(processor, state, UserField::Id.into())?;
        }
    } else if let Some(processor) = remaining {
        user.process_fields(processor, state, UserField::IpAddress.into())?;
    }
    Ok(())
}

fn user_needs_id(user: &User) -> bool {
    user.id.is_empty()
        && user.email.as_user_identifier().is_none()
        && user.username.as_user_identifier().is_none()
}

fn take_replaced_ip(user: &mut User) -> Annotated<IpAddr> {
    let ip = mem::take(&mut user.ip_address);
    user.ip_address
        .meta_mut()
        .add_remark(Remark::new(RemarkType::Removed, "pii:ip_address"));
    ip
}

#[cfg(test)]
mod tests {
    use relay_event_schema::protocol::User;
    use relay_protocol::{Annotated, RemarkType};
    use serde_json::json;

    use crate::{DataScrubbingConfig, ProjectPiiProcessor};

    #[test]
    fn test_ip_hash_preserves_removed_id() {
        let advanced = serde_json::from_value(json!({
            "applications": {"$user.ip_address": ["@ip:hash"]}
        }))
        .unwrap();
        // A previous Relay serialized the removed ID as null with a removal remark.
        let mut user = Annotated::<User>::from_json(
            r#"{
                "id": null,
                "ip_address": "192.0.2.1",
                "_meta": {"id": {"": {"rem": [["@anything:remove", "x"]]}}}
            }"#,
        )
        .unwrap()
        .into_value()
        .unwrap();
        let removed_id = user.id.clone();

        ProjectPiiProcessor::new(Some(&advanced), None)
            .scrub_event_user(&mut user)
            .unwrap();

        assert_eq!(user.id, removed_id);
        assert!(
            user.ip_address
                .meta()
                .is_fully_pseudonymized(user.ip_address.as_str().unwrap())
        );
    }

    #[test]
    fn test_deferred_ip_hash_respects_id_removal() {
        let advanced = serde_json::from_value(json!({
            "applications": {
                "$user.ip_address": ["@ip:hash"],
                "$user.id": ["@anything:remove"],
            }
        }))
        .unwrap();
        let legacy = DataScrubbingConfig {
            scrub_data: true,
            scrub_ip_addresses: true,
            sensitive_fields: vec!["email".to_owned()],
            ..Default::default()
        };
        let mut user = Annotated::<User>::from_json(
            r#"{"email":"alex@example.org","ip_address":"192.0.2.1"}"#,
        )
        .unwrap()
        .into_value()
        .unwrap();

        ProjectPiiProcessor::new(Some(&advanced), legacy.pii_config().as_ref())
            .scrub_event_user(&mut user)
            .unwrap();

        assert_eq!(user.email.as_str(), Some("[Filtered]"));
        assert!(user.ip_address.value().is_none());
        assert!(user.id.value().is_none());
        // The advanced rule must see the ID even though legacy rules triggered promotion.
        assert!(
            user.id
                .meta()
                .iter_remarks()
                .any(|r| r.ty == RemarkType::Removed)
        );
    }
}

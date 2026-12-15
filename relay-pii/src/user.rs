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
    let mut hashed = false;
    for processor in std::iter::once(&mut *first).chain(legacy.as_mut()) {
        if hashed {
            // Legacy rules can remove both the IP and the identifier blocking promotion.
            // Keep the hash in place until we know which destination's rules to apply.
            user.process_fields(processor, state, !(UserField::Id | UserField::IpAddress))?;
            if user_needs_id(user) {
                break;
            }
            return user.process_fields(processor, state, UserField::IpAddress.into());
        }

        // An empty ID with metadata (for example, a removal remark) must stay untouched.
        let source = user.ip_address.value().map(IpAddr::parsed);
        if !user.id.is_empty() || !matches!(source, Some(ParsedIp::Address(_))) {
            user.process_child_values(processor, state)?;
            continue;
        }

        // Visit the empty ID only if we populate it below.
        user.process_fields(processor, state, !UserField::Id)?;
        if let Some(ip) = user.ip_address.value() {
            match ip.parsed() {
                ParsedIp::Replacement => {
                    hashed = user.ip_address.meta().is_fully_pseudonymized(ip.as_str());
                    if !hashed && user_needs_id(user) {
                        remove_replaced_ip(user);
                    }
                }
                ParsedIp::Auto | ParsedIp::Address(_) => {}
            }
        }
    }

    if hashed && user_needs_id(user) {
        user.id = mem::take(&mut user.ip_address).map_value(|ip| ip.into_inner().into());
        remove_replaced_ip(user);
        for processor in std::iter::once(first).chain(legacy.as_mut()) {
            user.process_fields(processor, state, UserField::Id.into())?;
        }
    }
    Ok(())
}

fn user_needs_id(user: &User) -> bool {
    user.id.is_empty()
        && user.email.as_user_identifier().is_none()
        && user.username.as_user_identifier().is_none()
}

fn remove_replaced_ip(user: &mut User) {
    user.ip_address = Annotated::empty();
    user.ip_address
        .meta_mut()
        .add_remark(Remark::new(RemarkType::Removed, "pii:ip_address"));
}

#[cfg(test)]
mod tests {
    use relay_event_schema::protocol::User;
    use relay_protocol::{Annotated, RemarkType};
    use serde_json::json;

    use crate::ProjectPiiProcessor;

    #[test]
    fn test_deferred_ip_hash_respects_id_removal() {
        let advanced = serde_json::from_value(json!({
            "applications": {
                "$user.ip_address": ["@ip:hash"],
                "$user.id": ["@anything:remove"],
            }
        }))
        .unwrap();
        let legacy = serde_json::from_value(json!({
            "applications": {
                "$user.email": ["@anything:remove"],
                "$user.ip_address": ["@anything:remove"],
            }
        }))
        .unwrap();
        let mut user = Annotated::<User>::from_json(
            r#"{"email":"alex@example.org","ip_address":"192.0.2.1"}"#,
        )
        .unwrap()
        .into_value()
        .unwrap();

        ProjectPiiProcessor::new(Some(&advanced), Some(&legacy))
            .scrub_event_user(&mut user)
            .unwrap();

        assert!(user.email.value().is_none());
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

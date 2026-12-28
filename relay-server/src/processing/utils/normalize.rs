use std::time::Duration;

use relay_dynamic_config::{RetentionConfig, RetentionsConfig};
use relay_event_normalization::eap;
use relay_event_normalization::eap::time::TimeEnforcement;

use crate::envelope::EnvelopeHeaders;
use crate::extractors::RequestMeta;
use crate::processing::Context;
use crate::services::processor::MINIMUM_CLOCK_DRIFT;

/// Creates a lazy enrichment cache for one container from the transport headers.
pub fn user_agent(meta: &RequestMeta, infer: bool) -> eap::UserAgentNormalizer {
    eap::UserAgentNormalizer::new(
        infer.then(|| meta.user_agent()).flatten(),
        infer.then(|| meta.client_hints().sec_ch_ua).flatten(),
    )
}

/// Like [`user_agent`], but also derives `os.name` and `os.version`, as session items get them.
pub fn user_agent_with_os(meta: &RequestMeta, infer: bool) -> eap::UserAgentNormalizer {
    let hints = meta.client_hints();
    user_agent(meta, infer).with_os(
        infer.then_some(hints.sec_ch_ua_platform).flatten(),
        infer.then_some(hints.sec_ch_ua_platform_version).flatten(),
    )
}

/// Utility to create an [`eap::time::Config`].
pub fn time_config<F>(headers: &EnvelopeHeaders, f: F, ctx: Context<'_>) -> eap::time::Config
where
    F: FnOnce(&RetentionsConfig) -> Option<&RetentionConfig>,
{
    eap::time::Config {
        apply_sequence_shift: ctx.is_processing(),
        received_at: headers.meta().received_at(),
        sent_at: headers.sent_at(),
        max_in_past: Some(TimeEnforcement::Reject(retention_days_to_duration(
            ctx.to_forward().retention(f).standard,
        ))),
        max_in_future: ctx
            .config
            .max_secs_in_future()
            .try_into()
            .ok()
            .map(Duration::from_secs)
            .map(TimeEnforcement::Shift),
        minimum_clock_drift: MINIMUM_CLOCK_DRIFT,
    }
}

fn retention_days_to_duration(days: u16) -> Duration {
    const DAYS_TO_SECONDS: u64 = 24 * 60 * 60;
    Duration::from_secs(days as u64 * DAYS_TO_SECONDS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_days_to_duration() {
        assert_eq!(retention_days_to_duration(1), Duration::from_secs(86400));
    }
}

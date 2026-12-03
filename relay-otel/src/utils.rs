//! Shared helpers for OpenTelemetry transformations.

use chrono::{DateTime, Utc};

/// Converts an OTLP `*_unix_nano` timestamp to a UTC datetime.
///
/// Returns `None` for `0`, which OTLP uses to signal an unset timestamp, and for values that do
/// not fit into an `i64`.
pub fn nanos_to_utc(ts: u64) -> Option<DateTime<Utc>> {
    i64::try_from(ts)
        .ok()
        .filter(|&ts| ts > 0)
        .map(DateTime::from_timestamp_nanos)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nanos_to_utc() {
        assert_eq!(
            nanos_to_utc(1_544_712_660_300_000_000),
            DateTime::from_timestamp(1_544_712_660, 300_000_000)
        );
        assert_eq!(nanos_to_utc(0), None);
        assert_eq!(nanos_to_utc(u64::MAX), None);
    }
}

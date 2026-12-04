---
name: relay-best-practices
description: Review Relay changes against the Relay best practices. Use when reviewing Rust changes in Relay.
---

# Relay Best Practices

Review the change against [Relay Best Practices](https://develop.sentry.dev/ingestion/relay/relay-best-practices/). Report only problems the change introduces:

- **Forward compatibility:** Relay must not drop or truncate data it does not understand. Enums for SDK input need a catch-all variant, such as `Unknown(String)`.
- **Feature gates:** New functionality is gated. Use Sentry features for product features, global config for kill-switches and rollout rates, and Relay config only for environment-specific settings.
- **Regexes:** Compile once and cache (for example with `LazyLock`), never per item. Do not accept user-defined regexes. Prefer ASCII classes over Unicode ones such as `\w`.
- **CPU-heavy work:** (De-)serialization and other CPU-heavy work runs in the processor service's thread pool.
- **Data structures:** Fit the workload: `BTreeMap` for small maps, `hashbrown` with `ahash` for hot maps, `smallvec` for small vectors, and no periodic scans of large collections.
- **Untrusted input:** Limit payload and decompressed sizes, and avoid unbounded or exponential algorithms.
- **No panics:** Malformed input returns an error, never a panic.

/// A list of all valid [`platform`](super::Event::platform) identifiers.
pub const VALID_PLATFORMS: &[&str] = &[
    "as3",
    "c",
    "cfml",
    "cocoa",
    "csharp",
    "elixir",
    "go",
    "groovy",
    "haskell",
    "java",
    "javascript",
    "native",
    "node",
    "objc",
    "other",
    "perl",
    "php",
    "python",
    "ruby",
];

/// The version of the protocol that we assume a client speaks, if the client does not
/// provide the version in the request.
pub const DEFAULT_PROTOCOL_VERSION: u16 = 7;

/// The latest version of the protocol.
///
/// **Version History**:
///
/// - 8: Propagate dimensioned rate limits via `X-Sentry-Rate-Limits`.
pub const LATEST_PROTOCOL_VERSION: u16 = 8;

//! Tag keys that are URL dot segments.
use relay_event_normalization::{
    EventValidationConfig, NormalizationConfig, normalize_event, validate_event,
};
use relay_event_schema::protocol::Event;
use relay_protocol::Annotated;

fn normalized_tag_keys(json: &str) -> Vec<Option<String>> {
    let mut event = Annotated::<Event>::from_json(json).unwrap();
    validate_event(&mut event, &EventValidationConfig::default()).unwrap();
    normalize_event(&mut event, &NormalizationConfig::default());
    let tags = event.value().unwrap().tags.value().unwrap();
    tags.0
        .iter()
        .filter_map(|entry| entry.value())
        .map(|entry| entry.0.value().cloned())
        .collect()
}

#[test]
fn test_dot_segment_tag_keys_are_not_kept() {
    let keys = normalized_tag_keys(
        r#"{"tags": {"..": "a", ".": "b", "sentry:..": "d", "sentry:.": "e", "ok": "c"}}"#,
    );
    let kept: Vec<String> = keys.into_iter().flatten().collect();
    assert!(!kept.iter().any(|k| k == ".."), "kept keys: {kept:?}");
    assert!(!kept.iter().any(|k| k == "."), "kept keys: {kept:?}");
    assert!(
        !kept.iter().any(|k| k == "sentry:.." || k == "sentry:."),
        "kept keys: {kept:?}"
    );
    assert!(kept.iter().any(|k| k == "ok"), "kept keys: {kept:?}");
}

#[test]
fn test_dot_segment_tag_keys_in_pair_lists_are_not_kept() {
    let keys = normalized_tag_keys(r#"{"tags": [["..", "a"], [" .. ", "b"], ["ok", "c"]]}"#);
    let kept: Vec<String> = keys.into_iter().flatten().collect();
    // A padded key has its spaces replaced with `-`, so it is no longer `..`.
    assert_eq!(kept, vec!["-..-".to_owned(), "ok".to_owned()]);
}

#[test]
fn test_dotted_tag_keys_are_kept() {
    let keys = normalized_tag_keys(
        r#"{"tags": {"release.stage": "a", "...": "b", "a..b": "c", ".x": "d"}}"#,
    );
    let kept: Vec<String> = keys.into_iter().flatten().collect();
    for k in ["release.stage", "...", "a..b", ".x"] {
        assert!(
            kept.iter().any(|x| x == k),
            "missing {k}; kept keys: {kept:?}"
        );
    }
}

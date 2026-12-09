//! Check-in environment names.
use relay_monitors::{CheckIn, normalize, slugify_monitor_slug};

fn check_in(environment: &str) -> CheckIn {
    let json =
        format!(r#"{{"monitor_slug":"my-job","status":"ok","environment":"{environment}"}}"#);
    serde_json::from_str::<CheckIn>(&json).unwrap()
}

#[test]
fn test_dot_segment_environments_are_rejected() {
    for env in [".", ".."] {
        assert!(
            normalize(&mut check_in(env)).is_err(),
            "environment {env:?} was accepted"
        );
    }
}

#[test]
fn test_dotted_environments_are_accepted() {
    for env in ["production", "prod.eu", "...", "a..b"] {
        assert!(
            normalize(&mut check_in(env)).is_ok(),
            "environment {env:?} was rejected"
        );
    }
}

#[test]
fn test_dot_only_slug_slugifies_to_empty() {
    assert_eq!(slugify_monitor_slug(".."), "");
}

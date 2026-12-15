use std::cmp::Ordering;
use std::collections::{BTreeSet, HashSet};
use std::sync::OnceLock;

use regex::{RegexSet, RegexSetBuilder};

use crate::builtin::BUILTIN_RULES_MAP;
use crate::regexes::{self, PatternType};
use crate::{PiiConfig, PiiConfigError, Redaction, RuleSpec, RuleType, SelectorSpec};

/// Maximum depth for recursive rules;
const MAX_DEPTH: usize = 200;

/// Precompiled `RegexSet` prefilters for a single PII application's rules.
#[derive(Debug, Clone)]
pub(super) struct CompiledMatchers {
    pub has_anything: bool,
    pub has_key_patterns: bool,
    pub has_value_patterns: bool,
    pub key_set: Option<RegexSet>,
    pub value_set: Option<RegexSet>,
}

impl CompiledMatchers {
    fn build(rules: &[RuleRef]) -> Self {
        let mut has_anything = false;
        let mut key_patterns: Vec<String> = Vec::new();
        let mut value_patterns: Vec<String> = Vec::new();
        let mut seen_key: HashSet<String> = HashSet::new();
        let mut seen_value: HashSet<String> = HashSet::new();

        for rule in rules {
            if rule.ty == RuleType::Anything {
                has_anything = true;
                continue;
            }

            let case_insensitive = match &rule.ty {
                RuleType::Pattern(r) => r.pattern.is_case_insensitive(),
                RuleType::RedactPair(r) => r.key_pattern.is_case_insensitive(),
                _ => false,
            };

            for (pattern_type, regex, _) in regexes::get_regex_for_rule_type(&rule.ty) {
                let pat = if case_insensitive {
                    format!("(?i:{})", regex.as_str())
                } else {
                    regex.as_str().to_owned()
                };

                if matches!(pattern_type, PatternType::Key | PatternType::KeyValue)
                    && seen_key.insert(pat.clone())
                {
                    key_patterns.push(pat.clone());
                }
                if matches!(pattern_type, PatternType::Value | PatternType::KeyValue)
                    && seen_value.insert(pat.clone())
                {
                    value_patterns.push(pat);
                }
            }
        }

        let has_key_patterns = !key_patterns.is_empty();
        let has_value_patterns = !value_patterns.is_empty();

        let key_set = if has_key_patterns {
            RegexSetBuilder::new(&key_patterns).build().ok()
        } else {
            None
        };
        let value_set = if has_value_patterns {
            RegexSetBuilder::new(&value_patterns).build().ok()
        } else {
            None
        };

        Self {
            has_anything,
            has_key_patterns,
            has_value_patterns,
            key_set,
            value_set,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct CompiledApplication {
    pub selector: SelectorSpec,
    pub rules: Vec<RuleRef>,
    matchers: OnceLock<CompiledMatchers>,
}

impl CompiledApplication {
    pub fn matchers(&self) -> &CompiledMatchers {
        self.matchers
            .get_or_init(|| CompiledMatchers::build(&self.rules))
    }
}

/// A representation of `PiiConfig` that is more (CPU-)efficient for use in `PiiProcessor`.
///
/// It is lossy in the sense that it cannot be consumed by downstream Relays, so both versions have
/// to be kept around.
#[derive(Debug, Clone)]
pub struct CompiledPiiConfig {
    pub(super) applications: Vec<CompiledApplication>,
}

impl CompiledPiiConfig {
    /// Computes the compiled PII config.
    pub fn new(config: &PiiConfig) -> Self {
        let mut applications = Vec::new();
        for (selector, rules) in &config.applications {
            #[allow(clippy::mutable_key_type)]
            let mut rule_set = BTreeSet::default();
            let mut seen_ids = BTreeSet::default();
            for rule_id in rules {
                collect_rules(config, &mut rule_set, &mut seen_ids, rule_id, None, 0);
            }
            applications.push(CompiledApplication {
                selector: selector.clone(),
                rules: rule_set.into_iter().collect(),
                matchers: OnceLock::new(),
            });
        }

        CompiledPiiConfig { applications }
    }

    /// Force compilation of all regex patterns in this config.
    ///
    /// Used to verify that all patterns are valid regex.
    pub fn force_compile(&self) -> Result<(), PiiConfigError> {
        for rule in self.applications.iter().flat_map(|app| app.rules.iter()) {
            match &rule.ty {
                RuleType::Pattern(rule) => {
                    rule.pattern.compiled().map_err(|e| e.clone())?;
                }
                RuleType::RedactPair(rule) => {
                    rule.key_pattern.compiled().map_err(|e| e.clone())?;
                }
                RuleType::Anything
                | RuleType::Imei
                | RuleType::Mac
                | RuleType::Uuid
                | RuleType::Email
                | RuleType::Ip
                | RuleType::Creditcard
                | RuleType::Iban
                | RuleType::Userpath
                | RuleType::Pemkey
                | RuleType::UrlAuth
                | RuleType::UsSsn
                | RuleType::Bearer
                | RuleType::Jwt
                | RuleType::Password
                | RuleType::Cookies
                | RuleType::Multiple(_)
                | RuleType::Alias(_)
                | RuleType::Unknown(_) => {}
            }
        }
        Ok(())
    }
}

fn get_rule(config: &PiiConfig, id: &str) -> Option<RuleRef> {
    if let Some(spec) = config.rules.get(id) {
        Some(RuleRef::new(id.to_owned(), spec))
    } else {
        BUILTIN_RULES_MAP
            .get(id)
            .map(|spec| RuleRef::new(id.to_owned(), spec))
    }
}

#[allow(clippy::mutable_key_type)]
fn collect_rules(
    config: &PiiConfig,
    rules: &mut BTreeSet<RuleRef>,
    seen_ids: &mut BTreeSet<Box<str>>,
    rule_id: &str,
    parent: Option<RuleRef>,
    depth: usize,
) {
    if depth > MAX_DEPTH {
        return;
    }

    let rule = match get_rule(config, rule_id) {
        Some(rule) => rule,
        None => return,
    };

    if !seen_ids.insert(rule_id.into()) {
        return;
    }

    let rule = match parent {
        Some(parent) => rule.for_parent(parent),
        None => rule,
    };

    match rule.ty {
        RuleType::Multiple(ref m) => {
            let parent = if m.hide_inner {
                Some(rule.clone())
            } else {
                None
            };
            for rule_id in &m.rules {
                collect_rules(config, rules, seen_ids, rule_id, parent.clone(), depth + 1);
            }
        }
        RuleType::Alias(ref a) => {
            let parent = if a.hide_inner {
                Some(rule.clone())
            } else {
                None
            };
            collect_rules(config, rules, seen_ids, &a.rule, parent, depth + 1);
        }
        RuleType::Unknown(_) => {}
        _ => {
            rules.insert(rule);
        }
    }
}

/// Reference to a PII rule.
#[derive(Debug, Clone)]
pub(super) struct RuleRef {
    pub id: String,
    pub origin: String,
    pub ty: RuleType,
    pub redaction: Redaction,
}

impl RuleRef {
    fn new(id: String, spec: &RuleSpec) -> Self {
        RuleRef {
            origin: id.clone(),
            id,
            ty: spec.ty.clone(),
            redaction: spec.redaction.clone(),
        }
    }

    pub fn for_parent(self, parent: Self) -> Self {
        RuleRef {
            id: self.id,
            origin: parent.origin,
            ty: self.ty,
            redaction: match parent.redaction {
                Redaction::Default => self.redaction,
                _ => parent.redaction,
            },
        }
    }
}

impl PartialEq for RuleRef {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for RuleRef {}

impl PartialOrd for RuleRef {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RuleRef {
    fn cmp(&self, other: &Self) -> Ordering {
        self.id.cmp(&other.id)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::AliasRule;

    use super::*;

    #[test]
    fn cycle_singleton() {
        // a -> a
        let config = PiiConfig {
            rules: BTreeMap::from([(
                "a".to_owned(),
                RuleSpec {
                    ty: RuleType::Alias(AliasRule {
                        rule: "a".to_owned(),
                        hide_inner: false,
                    }),
                    redaction: Redaction::Default,
                },
            )]),
            ..Default::default()
        };
        #[allow(clippy::mutable_key_type)]
        let mut collected_rules = Default::default();
        let mut seen_ids = Default::default();
        collect_rules(&config, &mut collected_rules, &mut seen_ids, "a", None, 0);

        // The cycle has been removed:
        assert!(collected_rules.is_empty());
    }

    #[test]
    fn cycle_pair() {
        // a -> b -> a
        let config = PiiConfig {
            rules: BTreeMap::from([
                (
                    "a".to_owned(),
                    RuleSpec {
                        ty: RuleType::Alias(AliasRule {
                            rule: "b".to_owned(),
                            hide_inner: false,
                        }),
                        redaction: Redaction::Default,
                    },
                ),
                (
                    "b".to_owned(),
                    RuleSpec {
                        ty: RuleType::Alias(AliasRule {
                            rule: "a".to_owned(),
                            hide_inner: false,
                        }),
                        redaction: Redaction::Default,
                    },
                ),
            ]),
            ..Default::default()
        };
        #[allow(clippy::mutable_key_type)]
        let mut collected_rules = Default::default();
        let mut seen_ids = Default::default();
        collect_rules(&config, &mut collected_rules, &mut seen_ids, "a", None, 0);

        // The cycle has been removed:
        assert!(collected_rules.is_empty());
    }

    #[test]
    fn only_one_shared_rule_survives() {
        // When multiple aliases point to the same rule, only one of their names survives.
        // a -> c
        // b -> c
        let config = PiiConfig {
            rules: BTreeMap::from([
                (
                    "a".to_owned(),
                    RuleSpec {
                        ty: RuleType::Alias(AliasRule {
                            rule: "c".to_owned(),
                            hide_inner: true,
                        }),
                        redaction: Redaction::Default,
                    },
                ),
                (
                    "b".to_owned(),
                    RuleSpec {
                        ty: RuleType::Alias(AliasRule {
                            rule: "c".to_owned(),
                            hide_inner: true,
                        }),
                        redaction: Redaction::Default,
                    },
                ),
                (
                    "c".to_owned(),
                    RuleSpec {
                        ty: RuleType::Anything,
                        redaction: Redaction::Default,
                    },
                ),
            ]),
            ..Default::default()
        };
        #[allow(clippy::mutable_key_type)]
        let mut collected_rules = BTreeSet::new();
        let mut seen_ids = BTreeSet::new();
        collect_rules(&config, &mut collected_rules, &mut seen_ids, "a", None, 0);
        collect_rules(&config, &mut collected_rules, &mut seen_ids, "b", None, 0);

        let collected_rules: Vec<_> = collected_rules
            .into_iter()
            .map(|rr| (rr.origin, rr.id))
            .collect();

        insta::assert_debug_snapshot!(collected_rules, @r#"
        [
            (
                "a",
                "c",
            ),
        ]
        "#);
    }

    #[test]
    fn double_origin() {
        // a -> b -> c
        let config = PiiConfig {
            rules: BTreeMap::from([
                (
                    "a".to_owned(),
                    RuleSpec {
                        ty: RuleType::Alias(AliasRule {
                            rule: "b".to_owned(),
                            hide_inner: true,
                        }),
                        redaction: Redaction::Default,
                    },
                ),
                (
                    "b".to_owned(),
                    RuleSpec {
                        ty: RuleType::Alias(AliasRule {
                            rule: "c".to_owned(),
                            hide_inner: true,
                        }),
                        redaction: Redaction::Default,
                    },
                ),
                (
                    "c".to_owned(),
                    RuleSpec {
                        ty: RuleType::Anything,
                        redaction: Redaction::Default,
                    },
                ),
            ]),
            ..Default::default()
        };
        #[allow(clippy::mutable_key_type)]
        let mut collected_rules = Default::default();
        let mut seen_ids = Default::default();
        collect_rules(&config, &mut collected_rules, &mut seen_ids, "a", None, 0);

        let collected_rules: Vec<_> = collected_rules
            .into_iter()
            .map(|rr| (rr.origin, rr.id))
            .collect();

        insta::assert_debug_snapshot!(collected_rules, @r#"
        [
            (
                "a",
                "c",
            ),
        ]
        "#);
    }

    #[test]
    fn depth_bound() {
        // 0 -> 1 -> 2 ...
        let rule_fn = |i: usize| {
            (
                i.to_string(),
                RuleSpec {
                    ty: RuleType::Alias(AliasRule {
                        rule: (i + 1).to_string(),
                        hide_inner: false,
                    }),
                    redaction: Redaction::Default,
                },
            )
        };
        let config = PiiConfig {
            rules: BTreeMap::from_iter((0..1000).map(rule_fn)),
            ..Default::default()
        };
        #[allow(clippy::mutable_key_type)]
        let mut collected_rules = Default::default();
        let mut seen_ids = Default::default();
        collect_rules(&config, &mut collected_rules, &mut seen_ids, "0", None, 0);

        assert!(collected_rules.is_empty()); // does not crash
    }

    #[test]
    fn compiled_matchers_case_insensitive_redact_pair() {
        use crate::{LazyPattern, RedactPairRule};

        let config = PiiConfig {
            rules: BTreeMap::from([(
                "custom-secret".to_owned(),
                RuleSpec {
                    ty: RuleType::RedactPair(RedactPairRule {
                        key_pattern: LazyPattern::new("MySecret").case_insensitive(true),
                    }),
                    redaction: Redaction::Default,
                },
            )]),
            applications: BTreeMap::from([(
                "$string".parse().unwrap(),
                vec!["custom-secret".to_owned()],
            )]),
            ..Default::default()
        };

        let compiled = CompiledPiiConfig::new(&config);
        let matchers = compiled.applications[0].matchers();
        assert!(matchers.key_set.as_ref().unwrap().is_match("mysecret"));
        assert!(matchers.key_set.as_ref().unwrap().is_match("MYSECRET"));
        assert!(!matchers.key_set.as_ref().unwrap().is_match("other"));
        assert!(
            matchers
                .value_set
                .as_ref()
                .unwrap()
                .is_match("mysecret=12345")
        );
    }
}

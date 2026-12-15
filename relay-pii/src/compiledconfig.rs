use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};

use relay_event_schema::processor::{Path, Pii};
use smallvec::SmallVec;

use crate::builtin::BUILTIN_RULES_MAP;
use crate::selector::SelectorPathItem;
use crate::{PiiConfig, PiiConfigError, Redaction, RuleSpec, RuleType, SelectorSpec};

/// Lookup `key` (ASCII case-insensitively) in a `HashMap<String, V>` with lowercased keys,
/// using a stack buffer to avoid allocating for typical field names.
fn get_ignore_ascii_case<'a, V>(map: &'a HashMap<String, V>, key: &str) -> Option<&'a V> {
    if !key.bytes().any(|b| b.is_ascii_uppercase()) {
        return map.get(key);
    }
    if key.len() <= 64 {
        let mut buf = [0u8; 64];
        for (dst, &src) in buf.iter_mut().zip(key.as_bytes()) {
            *dst = src.to_ascii_lowercase();
        }
        // SAFETY: `key` is valid UTF-8 and `to_ascii_lowercase` only modifies ASCII bytes (< 0x80).
        let lowered = std::str::from_utf8(&buf[..key.len()]).ok()?;
        map.get(lowered)
    } else {
        map.get(&key.to_ascii_lowercase())
    }
}

/// Leaf-key dispatch table for `SelectorSpec::Or` selectors with many key-terminated `Path`
/// branches (such as `SENSITIVE_COOKIES` and `REPLACE_ONLY_SELECTOR`).
#[derive(Debug, Clone)]
struct LeafKeyIndex {
    by_key: HashMap<String, SmallVec<[usize; 4]>>,
    fallback: Vec<usize>,
}

/// Optional leaf-key dispatch index for `SelectorSpec::Or` selectors.
#[derive(Debug, Clone)]
pub(super) struct CompiledSelector {
    pub spec: SelectorSpec,
    leaf_index: Option<LeafKeyIndex>,
}

impl CompiledSelector {
    fn new(spec: SelectorSpec) -> Self {
        let leaf_index = match &spec {
            SelectorSpec::Or(branches) if branches.len() >= 4 => {
                let mut by_key: HashMap<String, SmallVec<[usize; 4]>> = HashMap::new();
                let mut fallback = Vec::new();
                let mut indexed = 0usize;
                for (idx, branch) in branches.iter().enumerate() {
                    if let SelectorSpec::Path(items) = branch
                        && let Some(SelectorPathItem::Key(k)) = items.last()
                    {
                        by_key.entry(k.to_ascii_lowercase()).or_default().push(idx);
                        indexed += 1;
                    } else {
                        fallback.push(idx);
                    }
                }
                (indexed >= 4).then_some(LeafKeyIndex { by_key, fallback })
            }
            _ => None,
        };
        Self { spec, leaf_index }
    }

    pub fn matches_path_with_pii(&self, path: &Path, pii: Pii, leaf_key: Option<&str>) -> bool {
        if let Some(ref index) = self.leaf_index
            && let SelectorSpec::Or(ref branches) = self.spec
        {
            if let Some(key) = leaf_key
                && let Some(indices) = get_ignore_ascii_case(&index.by_key, key)
                && indices
                    .iter()
                    .any(|&idx| branches[idx].matches_path_with_pii(path, pii))
            {
                return true;
            }
            return index
                .fallback
                .iter()
                .any(|&idx| branches[idx].matches_path_with_pii(path, pii));
        }

        self.spec.matches_path_with_pii(path, pii)
    }
}

/// Maximum depth for recursive rules;
const MAX_DEPTH: usize = 200;

#[derive(Debug, Clone)]
pub(super) struct CompiledApplication {
    pub selector: CompiledSelector,
    pub rules: Vec<RuleRef>,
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
                selector: CompiledSelector::new(selector.clone()),
                rules: rule_set.into_iter().collect(),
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
    fn compiled_selector_case_insensitive_and_fallback() {
        use std::borrow::Cow;

        use relay_event_schema::processor::{FieldAttrs, ProcessingState, ValueType};

        let long_key = "X".repeat(80);
        let selector = SelectorSpec::Or(vec![
            SelectorSpec::Path(vec![SelectorPathItem::Key("SessionId".to_owned())]),
            SelectorSpec::Path(vec![SelectorPathItem::Key("csrf".to_owned())]),
            SelectorSpec::Path(vec![SelectorPathItem::Key("token".to_owned())]),
            SelectorSpec::Path(vec![SelectorPathItem::Key(long_key.clone())]),
            SelectorSpec::Path(vec![SelectorPathItem::Type(ValueType::Number)]),
        ]);
        let compiled = CompiledSelector::new(selector);
        assert!(compiled.leaf_index.is_some());

        let attrs = FieldAttrs::new().pii(Pii::True);
        let root = ProcessingState::root();

        for (key, vt, expected) in [
            ("SESSIONID", ValueType::String, true),
            ("sessionid", ValueType::String, true),
            (&long_key.to_ascii_lowercase(), ValueType::String, true),
            ("unrelated", ValueType::String, false),
            ("unrelated", ValueType::Number, true),
        ] {
            let state = root.enter_borrowed(key, Some(Cow::Borrowed(&attrs)), Some(vt));
            let path = state.path();
            assert_eq!(
                compiled.matches_path_with_pii(&path, Pii::True, path.key()),
                expected,
                "mismatch for key={key}, vt={vt:?}"
            );
        }
    }
}

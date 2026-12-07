use std::cmp::Ordering;
use std::ops::Bound;

use relay_event_schema::processor::{
    self, ProcessValue, ProcessingAction, ProcessingResult, ProcessingState, Processor, ValueType,
};
use relay_event_schema::protocol::Attributes;
use relay_protocol::{Array, Empty, Meta, Object};

#[derive(Clone, Debug)]
struct SizeState {
    max_depth: Option<usize>,
    encountered_at_depth: usize,
    size_remaining: Option<usize>,
}

/// The action to take when deleting a value.
#[derive(Debug, Clone, Copy)]
enum DeleteAction {
    /// Delete the value without leaving a trace.
    Hard,
    /// Delete the value and leave a remark with the given rule ID.
    WithRemark(&'static str),
}

impl From<DeleteAction> for ProcessingAction {
    fn from(action: DeleteAction) -> Self {
        match action {
            DeleteAction::Hard => ProcessingAction::DeleteValueHard,
            DeleteAction::WithRemark(rule_id) => ProcessingAction::DeleteValueWithRemark(rule_id),
        }
    }
}

/// Processor for trimming EAP items (logs, V2 spans).
///
/// This primarily differs from the regular [`TrimmingProcessor`](crate::trimming::TrimmingProcessor)
/// in the handling of [`Attributes`]. This processor handles attributes as follows:
/// 1. Sort them by combined key and value size, where the key size is just the string length
///    and the value size is given by [`relay_event_schema::protocol::attribute_size`].
/// 2. Trim attributes one by one. Key lengths are counted for the attribute's size, but keys
///    aren't trimmed—if a key is too long, the attribute is simply discarded.
/// 3. If we run out of space, all subsequent attributes are discarded.
///
/// This means that large attributes will be trimmed or discarded before small ones.
#[derive(Default)]
pub struct TrimmingProcessor {
    size_state: Vec<SizeState>,
    removed_key_byte_budget: usize,
}

impl TrimmingProcessor {
    /// Creates a new trimming processor.
    pub fn new(removed_key_byte_budget: usize) -> Self {
        Self {
            size_state: Default::default(),
            removed_key_byte_budget,
        }
    }

    fn should_remove_container<T: Empty>(&self, value: &T, state: &ProcessingState<'_>) -> bool {
        // Heuristic to avoid trimming a value like `[1, 1, 1, 1, ...]` into `[null, null, null,
        // null, ...]`, making it take up more space.
        self.remaining_depth(state) == Some(1) && !value.is_empty()
    }

    #[inline]
    fn remaining_size(&self) -> Option<usize> {
        self.size_state
            .iter()
            .filter_map(|x| x.size_remaining)
            .min()
    }

    #[inline]
    fn remaining_depth(&self, state: &ProcessingState<'_>) -> Option<usize> {
        self.size_state
            .iter()
            .filter_map(|size_state| {
                // The current depth in the entire event payload minus the depth at which we found the
                // max_depth attribute is the depth where we are at in the property.
                let current_depth = state.depth() - size_state.encountered_at_depth;
                size_state
                    .max_depth
                    .map(|max_depth| max_depth.saturating_sub(current_depth))
            })
            .min()
    }

    fn consume_size(&mut self, state: Option<&ProcessingState>, default: usize) {
        let size = state.and_then(|s| s.bytes_size()).unwrap_or(default);
        for remaining in self
            .size_state
            .iter_mut()
            .filter_map(|state| state.size_remaining.as_mut())
        {
            *remaining = remaining.saturating_sub(size);
        }
    }

    /// Returns a [`DeleteAction`] for removing the given key.
    ///
    /// If there is enough `removed_key_byte_budget` left to accomodate the key,
    /// this will be [`DeleteAction::WithRemark`] (which causes a remark to be left).
    /// Otherwise, it will be [`DeleteAction::Hard`] (the key is removed without a trace).
    fn delete_value(&mut self, key: Option<&str>) -> DeleteAction {
        let len = key.map_or(0, |key| key.len());
        if len <= self.removed_key_byte_budget {
            self.removed_key_byte_budget -= len;
            DeleteAction::WithRemark("trimmed")
        } else {
            DeleteAction::Hard
        }
    }
}

impl Processor for TrimmingProcessor {
    fn before_process<T: ProcessValue>(
        &mut self,
        _: Option<&T>,
        _: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        // If we encounter a max_bytes or max_depth attribute it
        // resets the size and depth that is permitted below it.
        if state.max_bytes().is_some() || state.attrs().max_depth.is_some() {
            self.size_state.push(SizeState {
                size_remaining: state.max_bytes(),
                encountered_at_depth: state.depth(),
                max_depth: state.attrs().max_depth,
            });
        }

        if state.attrs().trim {
            let key = state.keys().next();
            if self.remaining_size() == Some(0) {
                return Err(self.delete_value(key).into());
            }
            if self.remaining_depth(state) == Some(0) {
                return Err(self.delete_value(key).into());
            }
        }
        Ok(())
    }

    fn after_process<T: ProcessValue>(
        &mut self,
        _value: Option<&T>,
        _: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        // If our current depth is the one where we found a bag_size attribute, this means we
        // are done processing a databag. Pop the bag size state.
        self.size_state
            .pop_if(|size_state| state.depth() == size_state.encountered_at_depth);

        // The general `TrimmingProcessor` counts consumed sizes at this point. We can't do this generically
        // because we want to count sizes using `size::attribute_size` for attribute values. Therefore, the
        // size accounting needs to happen in the processing functions themselves.

        Ok(())
    }
    fn process_u64(
        &mut self,
        _value: &mut u64,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        self.consume_size(Some(state), 8);
        Ok(())
    }

    fn process_i64(
        &mut self,
        _value: &mut i64,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        self.consume_size(Some(state), 8);
        Ok(())
    }

    fn process_f64(
        &mut self,
        _value: &mut f64,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        self.consume_size(Some(state), 8);
        Ok(())
    }

    fn process_bool(
        &mut self,
        _value: &mut bool,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        self.consume_size(Some(state), 1);
        Ok(())
    }

    fn process_string(
        &mut self,
        value: &mut String,
        meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        if let Some(max_chars) = state.max_chars() {
            crate::trimming::trim_string(value, meta, max_chars, state.attrs().max_chars_allowance);
        }

        if !state.attrs().trim {
            self.consume_size(Some(state), value.len());
            return Ok(());
        }

        if let Some(size_remaining) = self.remaining_size() {
            crate::trimming::trim_string(value, meta, size_remaining, 0);
        }

        self.consume_size(Some(state), value.len());

        Ok(())
    }

    fn process_array<T>(
        &mut self,
        value: &mut Array<T>,
        meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult
    where
        T: ProcessValue,
    {
        if !state.attrs().trim {
            return Ok(());
        }

        // If we need to check the bag size, then we go down a different path
        if !self.size_state.is_empty() {
            let original_length = value.len();

            if self.should_remove_container(value, state) {
                return Err(ProcessingAction::DeleteValueHard);
            }

            let mut split_index = None;
            for (index, item) in value.iter_mut().enumerate() {
                if self.remaining_size() == Some(0) {
                    split_index = Some(index);
                    break;
                }

                let item_state = state.enter_index(index, None, ValueType::for_field(item));
                processor::process_value(item, self, &item_state)?;
            }

            if let Some(split_index) = split_index {
                let mut i = split_index;

                for item in &mut value[split_index..] {
                    match self.delete_value(None) {
                        DeleteAction::Hard => break,
                        DeleteAction::WithRemark(rule_id) => {
                            processor::delete_with_remark(item, rule_id)
                        }
                    }

                    i += 1;
                }

                let _ = value.split_off(i);
            }

            if value.len() != original_length {
                meta.set_original_length(Some(original_length));
            }
        } else {
            value.process_child_values(self, state)?;
        }

        Ok(())
    }

    fn process_object<T>(
        &mut self,
        value: &mut Object<T>,
        meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult
    where
        T: ProcessValue,
    {
        if !state.attrs().trim {
            return Ok(());
        }

        // If we need to check the bag size, then we go down a different path
        if !self.size_state.is_empty() {
            let original_length = value.len();

            if self.should_remove_container(value, state) {
                return Err(ProcessingAction::DeleteValueHard);
            }

            let mut split_key = None;
            for (key, item) in value.iter_mut() {
                if self.remaining_size() == Some(0) {
                    split_key = Some(key.to_owned());
                    break;
                }

                let item_state = state.enter_borrowed(key, None, ValueType::for_field(item));
                processor::process_value(item, self, &item_state)?;
            }

            if let Some(split_key) = split_key {
                let mut i = split_key.as_str();

                // Morally this is just `range_mut(split_key.as_str()..)`, but that doesn't work for type
                // inference reasons.
                for (key, value) in value
                    .range_mut::<str, _>((Bound::Included(split_key.as_str()), Bound::Unbounded))
                {
                    i = key.as_str();

                    match self.delete_value(Some(key.as_ref())) {
                        DeleteAction::Hard => break,
                        DeleteAction::WithRemark(rule_id) => {
                            processor::delete_with_remark(value, rule_id)
                        }
                    }
                }

                let split_key = i.to_owned();
                let _ = value.split_off(&split_key);
            }

            if value.len() != original_length {
                meta.set_original_length(Some(original_length));
            }
        } else {
            value.process_child_values(self, state)?;
        }

        Ok(())
    }

    fn process_attributes(
        &mut self,
        attributes: &mut Attributes,
        meta: &mut Meta,
        state: &ProcessingState,
    ) -> ProcessingResult {
        if !state.attrs().trim {
            return Ok(());
        }

        // This counts the lengths of all attribute keys regardless of whether
        // the attribute itself is valid or invalid. Strictly speaking, this is
        // inconsistent with the trimming logic, which only counts keys of valid
        // attributes. This value sets the `original_value` on the attributes
        // collection for documentation purposes, and we accept this discrepancy
        // for now. The check below that skips the sort also uses this value, but
        // only when every attribute has a value. Then both counts are equal.
        // In any case this is fine to change.
        let original_length = relay_event_schema::protocol::attributes_size(attributes);

        // If all attributes fit into the remaining size, the processor trims and removes
        // nothing. Then we skip the sort and only subtract their size from the limit.
        //
        // The size check uses `<` and not `<=`. Once the remaining size is 0, the
        // processor removes every value after that, even an empty one. So when the
        // attributes fill the remaining size exactly, the processor can still remove
        // something.
        //
        // Attributes without a value always go through the sort. For each of these
        // attributes, the sort code takes the key length from `removed_key_byte_budget`,
        // and the result depends on the order.
        //
        // A depth limit can also remove values, so we only skip the sort without one.
        let fits = self
            .remaining_size()
            .is_none_or(|remaining| original_length < remaining);
        if fits
            && self.remaining_depth(state).is_none()
            && attributes.0.values().all(|v| v.value().is_some())
        {
            // The same size limit covers the rest of the item, such as the span's
            // attributes after a link's attributes. So we still subtract the size of
            // these attributes from the limit.
            self.consume_size(None, original_length);
            return Ok(());
        }

        // Sort attributes by key + value size so small attributes are more likely to be preserved.
        // Attributes with missing values will be sorted at the beginning.
        let inner = std::mem::take(&mut attributes.0);
        let mut sorted: Vec<_> = inner.into_iter().collect();
        sorted.sort_by(
            |(k1, v1), (k2, v2)| match (v1.value().is_some(), v2.value().is_some()) {
                (false, false) => k1.len().cmp(&k2.len()),
                (false, true) => Ordering::Less,
                (true, false) => Ordering::Greater,
                (true, true) => (k1.len() + relay_event_schema::protocol::attribute_size(v1))
                    .cmp(&(k2.len() + relay_event_schema::protocol::attribute_size(v2))),
            },
        );

        // Drop keys without values once we run out of
        // `removed_key_budget`.
        sorted.retain(|(k, v)| {
            if v.value().is_some() {
                return true;
            }

            match self.delete_value(Some(k)) {
                DeleteAction::Hard => false,
                DeleteAction::WithRemark(_) => true,
            }
        });

        let mut split_idx = None;
        for (idx, (key, value)) in sorted.iter_mut().enumerate() {
            if value.value().is_none() {
                // Keys without values were already treated in the `retain` above.
                // In any case, we don't want such keys to be counted against the
                // trimming size budget.
                continue;
            }
            if let Some(remaining) = self.remaining_size()
                && remaining < key.len()
            {
                split_idx = Some(idx);
                break;
            }

            self.consume_size(None, key.len());

            let value_state = state.enter_borrowed(key, None, ValueType::for_field(value));
            processor::process_value(value, self, &value_state)?;
        }

        if let Some(split_idx) = split_idx {
            let mut i = split_idx;

            for (key, value) in &mut sorted[split_idx..] {
                match self.delete_value(Some(key.as_ref())) {
                    DeleteAction::Hard => break,
                    DeleteAction::WithRemark(rule_id) => {
                        processor::delete_with_remark(value, rule_id)
                    }
                }

                i += 1;
            }

            let _ = sorted.split_off(i);
        }

        attributes.0 = sorted.into_iter().collect();

        let new_size = relay_event_schema::protocol::attributes_size(attributes);
        if new_size != original_length {
            meta.set_original_length(Some(original_length));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use relay_event_schema::protocol::{AttributeType, AttributeValue};
    use relay_protocol::{
        Annotated, FromValue, IntoValue, SerializableAnnotated, Value, assert_annotated_snapshot,
    };

    use super::*;

    #[derive(Debug, Clone, Empty, IntoValue, FromValue, ProcessValue)]
    struct TestObject {
        #[metastructure(max_chars = 10, trim = true)]
        body: Annotated<String>,
        // This should neither be trimmed nor factor into size calculations.
        #[metastructure(trim = false, bytes_size = 0)]
        number: Annotated<u64>,
        // This should count as 10B.
        #[metastructure(trim = false, bytes_size = 10)]
        other_number: Annotated<u64>,
        #[metastructure(max_bytes = 40, trim = true)]
        attributes: Annotated<Attributes>,
        #[metastructure(trim = true)]
        footer: Annotated<String>,
    }

    #[test]
    fn test_split_on_string() {
        let mut attributes = Attributes::new();

        attributes.insert("small", 17); // 13B
        attributes.insert("medium string", "This string should be trimmed"); // 42B
        attributes.insert("attribute is very large and should be removed", true); // 47B

        let mut value = Annotated::new(TestObject {
            attributes: Annotated::new(attributes),
            number: Annotated::empty(),
            other_number: Annotated::empty(),
            body: Annotated::new("This is longer than allowed".to_owned()),
            footer: Annotated::empty(),
        });

        let mut processor = TrimmingProcessor::new(100);

        let state = ProcessingState::new_root(Default::default(), []);
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&value), @r###"
        {
          "body": "This is...",
          "attributes": {
            "attribute is very large and should be removed": null,
            "medium string": {
              "type": "string",
              "value": "This string..."
            },
            "small": {
              "type": "integer",
              "value": 17
            }
          },
          "_meta": {
            "attributes": {
              "": {
                "len": 101
              },
              "attribute is very large and should be removed": {
                "": {
                  "rem": [
                    [
                      "trimmed",
                      "x"
                    ]
                  ]
                }
              },
              "medium string": {
                "value": {
                  "": {
                    "rem": [
                      [
                        "!limit",
                        "s",
                        11,
                        14
                      ]
                    ],
                    "len": 29
                  }
                }
              }
            },
            "body": {
              "": {
                "rem": [
                  [
                    "!limit",
                    "s",
                    7,
                    10
                  ]
                ],
                "len": 27
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_one_byte_left() {
        let mut attributes = Attributes::new();

        // First attribute + key of second attribute is 39B, leaving exactly one
        // byte for the second attribute's value.
        attributes.insert("small attribute", 17); // 23B
        attributes.insert("medium attribute", "This string should be trimmed"); // 45B

        let mut value = Annotated::new(TestObject {
            attributes: Annotated::new(attributes),
            number: Annotated::empty(),
            other_number: Annotated::empty(),
            body: Annotated::new("This is longer than allowed".to_owned()),
            footer: Annotated::empty(),
        });

        let mut processor = TrimmingProcessor::new(100);

        let state = ProcessingState::new_root(Default::default(), []);
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&value), @r###"
        {
          "body": "This is...",
          "attributes": {
            "medium attribute": {
              "type": "string",
              "value": "..."
            },
            "small attribute": {
              "type": "integer",
              "value": 17
            }
          },
          "_meta": {
            "attributes": {
              "": {
                "len": 68
              },
              "medium attribute": {
                "value": {
                  "": {
                    "rem": [
                      [
                        "!limit",
                        "s",
                        0,
                        3
                      ]
                    ],
                    "len": 29
                  }
                }
              }
            },
            "body": {
              "": {
                "rem": [
                  [
                    "!limit",
                    "s",
                    7,
                    10
                  ]
                ],
                "len": 27
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_overaccept_number() {
        let mut attributes = Attributes::new();

        // The attribute size would get used up by the value of "attribute with long name".
        // Nevertheless, we accept this attribute, thereby overaccepting 5B.
        attributes.insert("small", "abcdefgh"); // 5 + 8 = 13B
        attributes.insert("attribute with long name", 71); // 24 + 8 = 32B
        attributes.insert("attribute is very large and should be removed", true); // 46 + 1 = 47B

        let mut value = Annotated::new(TestObject {
            attributes: Annotated::new(attributes),
            number: Annotated::empty(),
            other_number: Annotated::empty(),
            body: Annotated::new("This is longer than allowed".to_owned()),
            footer: Annotated::empty(),
        });

        let mut processor = TrimmingProcessor::new(100);

        let state = ProcessingState::new_root(Default::default(), []);
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&value), @r###"
        {
          "body": "This is...",
          "attributes": {
            "attribute is very large and should be removed": null,
            "attribute with long name": {
              "type": "integer",
              "value": 71
            },
            "small": {
              "type": "string",
              "value": "abcdefgh"
            }
          },
          "_meta": {
            "attributes": {
              "": {
                "len": 91
              },
              "attribute is very large and should be removed": {
                "": {
                  "rem": [
                    [
                      "trimmed",
                      "x"
                    ]
                  ]
                }
              }
            },
            "body": {
              "": {
                "rem": [
                  [
                    "!limit",
                    "s",
                    7,
                    10
                  ]
                ],
                "len": 27
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_max_item_size() {
        let mut attributes = Attributes::new();

        attributes.insert("small", 17); // 13B
        attributes.insert("medium string", "This string should be trimmed"); // 42B
        attributes.insert("attribute is very large and should be removed", true); // 47B

        let mut value = Annotated::new(TestObject {
            attributes: Annotated::new(attributes),
            number: Annotated::new(0),
            other_number: Annotated::new(0),
            body: Annotated::new("Short".to_owned()),
            footer: Annotated::new("Hello World".to_owned()),
        });

        let mut processor = TrimmingProcessor::new(100);

        // The `body` takes up 5B, `other_number` 10B, the `"small"` attribute 13B, and the key "medium string" another 13B.
        // That leaves 9B for the string's value.
        // Note that the `number` field doesn't take up any size.
        // The `"footer"` is removed because it comes after the attributes and there's no space left.
        let state = ProcessingState::root_builder().max_bytes(50).build();
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&value), @r###"
        {
          "body": "Short",
          "number": 0,
          "other_number": 0,
          "attributes": {
            "attribute is very large and should be removed": null,
            "medium string": {
              "type": "string",
              "value": "This s..."
            },
            "small": {
              "type": "integer",
              "value": 17
            }
          },
          "footer": null,
          "_meta": {
            "attributes": {
              "": {
                "len": 101
              },
              "attribute is very large and should be removed": {
                "": {
                  "rem": [
                    [
                      "trimmed",
                      "x"
                    ]
                  ]
                }
              },
              "medium string": {
                "value": {
                  "": {
                    "rem": [
                      [
                        "!limit",
                        "s",
                        6,
                        9
                      ]
                    ],
                    "len": 29
                  }
                }
              }
            },
            "footer": {
              "": {
                "rem": [
                  [
                    "trimmed",
                    "x"
                  ]
                ]
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_array_attribute() {
        let mut attributes = Attributes::new();

        let array = vec![
            Annotated::new("first string".into()),
            Annotated::new("second string".into()),
            Annotated::new("another string".into()),
            Annotated::new("last string".into()),
        ];

        attributes.insert(
            "array",
            AttributeValue {
                ty: Annotated::new(AttributeType::Array),
                value: Annotated::new(Value::Array(array)),
            },
        );

        let mut value = Annotated::new(TestObject {
            attributes: Annotated::new(attributes),
            number: Annotated::empty(),
            other_number: Annotated::empty(),
            body: Annotated::new("Short".to_owned()),
            footer: Annotated::empty(),
        });

        let mut processor = TrimmingProcessor::new(100);
        let state = ProcessingState::new_root(Default::default(), []);
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        // The key `"array"` and the first and second array value take up 5 + 12 + 13 = 30B in total,
        // leaving 10B for the third array value and nothing for the last.
        insta::assert_json_snapshot!(SerializableAnnotated(&value), @r###"
        {
          "body": "Short",
          "attributes": {
            "array": {
              "type": "array",
              "value": [
                "first string",
                "second string",
                "another...",
                null
              ]
            }
          },
          "_meta": {
            "attributes": {
              "": {
                "len": 55
              },
              "array": {
                "value": {
                  "2": {
                    "": {
                      "rem": [
                        [
                          "!limit",
                          "s",
                          7,
                          10
                        ]
                      ],
                      "len": 14
                    }
                  },
                  "3": {
                    "": {
                      "rem": [
                        [
                          "trimmed",
                          "x"
                        ]
                      ]
                    }
                  }
                }
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_oversized_key_does_not_consume_global_limit() {
        let mut attributes = Attributes::new();
        attributes.insert("a", 1); // 9B
        attributes.insert("this_key_is_exactly_35_chars_long!!", true); // 35B key + 1B = 36B

        let mut value = Annotated::new(TestObject {
            body: Annotated::new("Hi".to_owned()), // 2B
            number: Annotated::new(0),
            other_number: Annotated::empty(),
            attributes: Annotated::new(attributes),
            footer: Annotated::new("Hello World".to_owned()), // 11B
        });

        let mut processor = TrimmingProcessor::new(100);
        let state = ProcessingState::root_builder().max_bytes(30).build();
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&value), @r###"
        {
          "body": "Hi",
          "number": 0,
          "attributes": {
            "a": {
              "type": "integer",
              "value": 1
            },
            "this_key_is_exactly_35_chars_long!!": null
          },
          "footer": "Hello World",
          "_meta": {
            "attributes": {
              "": {
                "len": 45
              },
              "this_key_is_exactly_35_chars_long!!": {
                "": {
                  "rem": [
                    [
                      "trimmed",
                      "x"
                    ]
                  ]
                }
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_invalid_values() {
        let mut attributes = Attributes::new();
        attributes.insert("small", 17); // 13B
        attributes.insert("medium string", "This string should be trimmed"); // 42B
        attributes.insert("attribute is very large and should be removed", true); // 47B
        // Manually insert "broken" attributes. We have enough `removed_key_byte_budget`
        // for the first but not the second.
        attributes
            .0
            .insert("removed attribute".to_owned(), Annotated::empty());
        attributes
            .0
            .insert("another removed attribute".to_owned(), Annotated::empty());

        let mut attributes = Annotated::new(attributes);

        let state = ProcessingState::root_builder().max_bytes(40).build();
        processor::process_value(&mut attributes, &mut TrimmingProcessor::new(20), &state).unwrap();
        let attributes_after_trimming = attributes.clone();
        processor::process_value(&mut attributes, &mut TrimmingProcessor::new(20), &state).unwrap();

        assert_eq!(
            &attributes, &attributes_after_trimming,
            "trimming should be idempotent"
        );

        insta::assert_json_snapshot!(SerializableAnnotated(&attributes), @r###"
        {
          "medium string": {
            "type": "string",
            "value": "This string..."
          },
          "removed attribute": null,
          "small": {
            "type": "integer",
            "value": 17
          },
          "_meta": {
            "": {
              "len": 143
            },
            "medium string": {
              "value": {
                "": {
                  "rem": [
                    [
                      "!limit",
                      "s",
                      11,
                      14
                    ]
                  ],
                  "len": 29
                }
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_attributes_fit() {
        let mut attributes = Attributes::new();
        attributes.insert("small", 17); // 13B
        attributes.insert("string", "fits"); // 10B
        attributes.insert("flag", true); // 5B

        let mut attributes = Annotated::new(attributes);
        let expected = attributes.clone();

        let state = ProcessingState::root_builder().max_bytes(40).build();
        processor::process_value(&mut attributes, &mut TrimmingProcessor::new(100), &state)
            .unwrap();

        assert_eq!(attributes, expected);
    }

    #[test]
    fn test_attributes_fit_use_shared_limit() {
        let mut attributes = Attributes::new();
        attributes.insert("small", 17); // 13B

        let mut value = Annotated::new(TestObject {
            body: Annotated::empty(),
            number: Annotated::empty(),
            other_number: Annotated::empty(),
            attributes: Annotated::new(attributes),
            footer: Annotated::new("This footer is 24 bytes!".to_owned()), // 24B
        });

        // The attributes fit, but they leave only 17B for the footer.
        let state = ProcessingState::root_builder().max_bytes(30).build();
        processor::process_value(&mut value, &mut TrimmingProcessor::new(100), &state).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&value), @r###"
        {
          "attributes": {
            "small": {
              "type": "integer",
              "value": 17
            }
          },
          "footer": "This footer is...",
          "_meta": {
            "footer": {
              "": {
                "rem": [
                  [
                    "!limit",
                    "s",
                    14,
                    17
                  ]
                ],
                "len": 24
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_attributes_fit_with_missing_value() {
        let mut attributes = Attributes::new();
        attributes.insert("small", 17); // 13B
        attributes
            .0
            .insert("removed attribute".to_owned(), Annotated::empty());

        let mut attributes = Annotated::new(attributes);

        // The attributes fit, but there is no `removed_key_byte_budget` left for the
        // attribute without a value, so the processor removes it without a trace.
        let state = ProcessingState::root_builder().max_bytes(40).build();
        processor::process_value(&mut attributes, &mut TrimmingProcessor::new(0), &state).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&attributes), @r###"
        {
          "small": {
            "type": "integer",
            "value": 17
          },
          "_meta": {
            "": {
              "len": 30
            }
          }
        }
        "###);
    }

    #[test]
    fn test_attributes_fit_with_depth_limit() {
        #[derive(Debug, Clone, Empty, IntoValue, FromValue, ProcessValue)]
        struct DepthObject {
            #[metastructure(max_depth = 2, trim = true)]
            attributes: Annotated<Attributes>,
        }

        let mut attributes = Attributes::new();
        attributes.insert("small", 17); // 13B

        let mut value = Annotated::new(DepthObject {
            attributes: Annotated::new(attributes),
        });

        // The attributes fit, but the value is deeper than the depth limit allows.
        let state = ProcessingState::new_root(Default::default(), []);
        processor::process_value(&mut value, &mut TrimmingProcessor::new(100), &state).unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&value), @r###"
        {
          "attributes": {
            "small": {
              "type": "integer",
              "value": null
            }
          },
          "_meta": {
            "attributes": {
              "": {
                "len": 13
              },
              "small": {
                "value": {
                  "": {
                    "rem": [
                      [
                        "trimmed",
                        "x"
                      ]
                    ]
                  }
                }
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_attributes_fit_exactly() {
        let mut attributes = Attributes::new();

        // The attribute fills the remaining size exactly. The processor handles the
        // empty string after the remaining size is 0 and removes it.
        let array = vec![
            Annotated::new("abc".into()),
            Annotated::new(String::new().into()),
        ];
        attributes.insert(
            "b",
            AttributeValue {
                ty: Annotated::new(AttributeType::Array),
                value: Annotated::new(Value::Array(array)),
            },
        ); // 4B

        let mut attributes = Annotated::new(attributes);

        let state = ProcessingState::root_builder().max_bytes(4).build();
        processor::process_value(&mut attributes, &mut TrimmingProcessor::new(100), &state)
            .unwrap();

        insta::assert_json_snapshot!(SerializableAnnotated(&attributes), @r###"
        {
          "b": {
            "type": "array",
            "value": [
              "abc",
              null
            ]
          },
          "_meta": {
            "b": {
              "value": {
                "1": {
                  "": {
                    "rem": [
                      [
                        "trimmed",
                        "x"
                      ]
                    ]
                  }
                }
              }
            }
          }
        }
        "###);
    }

    #[test]
    fn test_tuple_inner_trim_settings() {
        #[derive(Debug, Clone, Empty, IntoValue, FromValue, ProcessValue)]
        struct Outer {
            inner: Annotated<TestTuple>,
        }

        #[derive(Debug, Clone, Empty, IntoValue, FromValue, ProcessValue)]
        struct TestTuple(#[metastructure(max_bytes = 10, trim = true)] String);

        let mut value = Annotated::new(Outer {
            inner: Annotated::new(TestTuple("This is longer than allowed".to_owned())),
        });

        let mut processor = TrimmingProcessor::new(100);
        let state = ProcessingState::new_root(Default::default(), []);
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        assert_annotated_snapshot!(value, @r#"
        {
          "inner": "This is...",
          "_meta": {
            "inner": {
              "": {
                "rem": [
                  [
                    "!limit",
                    "s",
                    7,
                    10
                  ]
                ],
                "len": 27
              }
            }
          }
        }
        "#);
    }

    #[test]
    fn test_enum_inner_trim_settings() {
        #[derive(Debug, Clone, Empty, IntoValue, FromValue, ProcessValue)]
        struct Outer {
            inner: Annotated<TestEnum>,
        }

        #[derive(Debug, Clone, Empty, IntoValue, FromValue, ProcessValue)]
        enum TestEnum {
            Inner(#[metastructure(max_bytes = 10, trim = true)] TestEnumInner),
            #[metastructure(fallback_variant)]
            Other(#[metastructure(max_bytes = 10, trim = true)] Object<Value>),
        }

        #[derive(Debug, Clone, Empty, IntoValue, FromValue, ProcessValue)]
        struct TestEnumInner {
            value: Annotated<String>,
        }

        let mut value = Annotated::new(Outer {
            inner: Annotated::new(TestEnum::Inner(TestEnumInner {
                value: Annotated::new("This is longer than allowed".to_owned()),
            })),
        });

        let mut processor = TrimmingProcessor::new(100);
        let state = ProcessingState::new_root(Default::default(), []);
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        assert_annotated_snapshot!(value, @r#"
        {
          "inner": {
            "value": "This is...",
            "type": "inner"
          },
          "_meta": {
            "inner": {
              "value": {
                "": {
                  "rem": [
                    [
                      "!limit",
                      "s",
                      7,
                      10
                    ]
                  ],
                  "len": 27
                }
              }
            }
          }
        }
        "#);

        let mut value = Annotated::new(Outer {
            inner: Annotated::new(TestEnum::Other({
                let mut other = Object::new();
                other.insert(
                    "foo".to_owned(),
                    Value::String("This is longer than allowed".to_owned()).into(),
                );
                other
            })),
        });

        let mut processor = TrimmingProcessor::new(100);
        let state = ProcessingState::new_root(Default::default(), []);
        processor::process_value(&mut value, &mut processor, &state).unwrap();

        assert_annotated_snapshot!(value, @r#"
        {
          "inner": {
            "foo": "This is..."
          },
          "_meta": {
            "inner": {
              "foo": {
                "": {
                  "rem": [
                    [
                      "!limit",
                      "s",
                      7,
                      10
                    ]
                  ],
                  "len": 27
                }
              }
            }
          }
        }
        "#);
    }
}

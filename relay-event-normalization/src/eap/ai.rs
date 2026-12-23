use std::time::Duration;

use relay_conventions::attributes::*;
use relay_protocol::{Annotated, Value};

use crate::ModelMetadata;
use crate::eap::AttributesLike;
use crate::span::ai;
use crate::statsd::{Counters, map_origin_to_integration, platform_tag};

/// Span fields which transaction spans store outside of their attributes.
///
/// If a field is missing, the corresponding attribute is used instead.
#[derive(Clone, Copy, Debug, Default)]
pub struct SpanFields<'a> {
    /// The span operation, defaults to [`SENTRY__OP`].
    pub op: Option<&'a str>,
    /// The span origin, defaults to [`SENTRY__ORIGIN`].
    pub origin: Option<&'a str>,
    /// The span platform, defaults to [`SENTRY__PLATFORM`].
    pub platform: Option<&'a str>,
}

/// Normalizes AI attributes of streamed and transaction spans.
///
/// This aggressively overwrites existing AI attributes, except for existing model costs and total
/// tokens, in order to guarantee a consistent data set for the AI product module.
///
/// Callers may choose to only run this normalization in processing mode to not have the
/// normalization run multiple times.
pub fn normalize_ai(
    attributes: &mut Annotated<impl AttributesLike>,
    fields: SpanFields<'_>,
    duration: Option<Duration>,
    model_metadata: Option<&ModelMetadata>,
) {
    let Some(attributes) = attributes.value_mut() else {
        return;
    };

    // Specifically only apply normalizations if the item is recognized as an AI item by the
    // product.
    if !is_ai_item(attributes, fields.op) {
        return;
    }

    normalize_model(attributes);
    normalize_agent_name(attributes);
    normalize_ai_type(attributes, fields.op);
    normalize_total_tokens(attributes);
    normalize_tokens_per_second(attributes, duration);
    normalize_context_utilization(attributes, model_metadata);
    normalize_ai_costs(attributes, fields, model_metadata);
    normalize_tool_call_result_size(attributes);
}

/// Returns whether the item is should have AI normalizations applied.
pub(crate) fn is_ai_item(attributes: &impl AttributesLike, op: Option<&str>) -> bool {
    // The product indicator whether we consider an item to be an EAP item.
    if attributes.get_value(GEN_AI__OPERATION__TYPE).is_some() {
        return true;
    }

    // We use the operation name to infer the operation type.
    if attributes.get_value(GEN_AI__OPERATION__NAME).is_some() {
        return true;
    }

    // Older SDKs may only send a (span) op which we also use to infer the operation type.
    let op = op.or_else(|| extract_string_value(attributes, SENTRY__OP));
    op.is_some_and(|op| op.starts_with("gen_ai.") || op.starts_with("ai."))
}

/// Normalizes the [`GEN_AI__RESPONSE__MODEL`] attribute by defaulting to the [`GEN_AI__REQUEST__MODEL`] if it is missing.
fn normalize_model(attributes: &mut impl AttributesLike) {
    default_to_attribute(attributes, GEN_AI__RESPONSE__MODEL, GEN_AI__REQUEST__MODEL);
}

/// Normalizes the [`GEN_AI__AGENT__NAME`] attribute by defaulting to the [`GEN_AI__FUNCTION_ID`] if it is missing.
fn normalize_agent_name(attributes: &mut impl AttributesLike) {
    default_to_attribute(attributes, GEN_AI__AGENT__NAME, GEN_AI__FUNCTION_ID);
}

/// Normalizes the [`GEN_AI__OPERATION__TYPE`] and infers it from the AI operation if it is missing.
fn normalize_ai_type(attributes: &mut impl AttributesLike, op: Option<&str>) {
    let op_name = extract_string_value(attributes, GEN_AI__OPERATION__NAME)
        .or(op)
        .or_else(|| extract_string_value(attributes, SENTRY__OP))
        .and_then(ai::infer_ai_operation_type)
        .unwrap_or_else(|| ai::default_ai_operation_type(attributes));

    attributes.insert_value(GEN_AI__OPERATION__TYPE, op_name.to_owned());
}

/// Calculates the [`GEN_AI__USAGE__TOTAL_TOKENS`] attribute if it is missing.
fn normalize_total_tokens(attributes: &mut impl AttributesLike) {
    // Totals sent by the SDK can include tokens which are not part of the input or output tokens.
    if attributes
        .get_value(GEN_AI__USAGE__TOTAL_TOKENS)
        .and_then(|v| v.as_f64())
        .is_some()
    {
        return;
    }

    let input_tokens = attributes
        .get_value(GEN_AI__USAGE__INPUT_TOKENS)
        .and_then(|v| v.as_f64());

    let output_tokens = attributes
        .get_value(GEN_AI__USAGE__OUTPUT_TOKENS)
        .and_then(|v| v.as_f64());

    if input_tokens.is_none() && output_tokens.is_none() {
        return;
    }

    let total_tokens = input_tokens.unwrap_or(0.0) + output_tokens.unwrap_or(0.0);
    attributes.insert_value(GEN_AI__USAGE__TOTAL_TOKENS, total_tokens);
}

/// Calculates the [`GEN_AI__RESPONSE__TOKENS_PER_SECOND`] attribute.
fn normalize_tokens_per_second(attributes: &mut impl AttributesLike, duration: Option<Duration>) {
    let Some(duration) = duration.filter(|d| !d.is_zero()) else {
        return;
    };

    let output_tokens = attributes
        .get_value(GEN_AI__USAGE__OUTPUT_TOKENS)
        .and_then(|v| v.as_f64())
        .filter(|v| *v > 0.0);

    if let Some(output_tokens) = output_tokens {
        let tps = output_tokens / duration.as_secs_f64();
        attributes.insert_value(GEN_AI__RESPONSE__TOKENS_PER_SECOND, tps);
    }
}

/// Sets the context window size and utilization for the model.
fn normalize_context_utilization(
    attributes: &mut impl AttributesLike,
    model_metadata: Option<&ModelMetadata>,
) {
    let model_id = attributes
        .get_value(GEN_AI__RESPONSE__MODEL)
        .and_then(|v| v.as_str());

    let context_size = model_id.and_then(|id| model_metadata.and_then(|m| m.context_size(id)));

    let Some(context_size) = context_size else {
        return;
    };

    attributes.insert_value(GEN_AI__CONTEXT__WINDOW_SIZE, context_size as i64);

    let total_tokens = attributes
        .get_value(GEN_AI__USAGE__TOTAL_TOKENS)
        .and_then(|v| v.as_f64());

    if let Some(total_tokens) = total_tokens {
        attributes.insert_value(
            GEN_AI__CONTEXT__UTILIZATION,
            total_tokens / context_size as f64,
        );
    }
}

/// Calculates model costs and serializes them into attributes.
fn normalize_ai_costs(
    attributes: &mut impl AttributesLike,
    fields: SpanFields<'_>,
    model_metadata: Option<&ModelMetadata>,
) {
    // Preserve a valid attached total cost because Relay cannot calculate costs for self-hosted or
    // otherwise unknown models.
    if ai::has_valid_total_cost(attributes) {
        return;
    }

    let origin = fields
        .origin
        .or_else(|| extract_string_value(attributes, SENTRY__ORIGIN));
    let platform = fields
        .platform
        .or_else(|| extract_string_value(attributes, SENTRY__PLATFORM));

    let integration = map_origin_to_integration(origin);
    let platform_tag = platform_tag(platform);

    let Some(model_id) = attributes
        .get_value(GEN_AI__RESPONSE__MODEL)
        .and_then(|v| v.as_str())
    else {
        relay_statsd::metric!(
            counter(Counters::GenAiCostCalculationResult) += 1,
            result = "calculation_no_model_id_available",
            integration = integration,
            platform = platform_tag,
        );
        return;
    };

    let Some(model_cost) = model_metadata.and_then(|m| m.cost_per_token(model_id)) else {
        relay_statsd::metric!(
            counter(Counters::GenAiCostCalculationResult) += 1,
            result = "calculation_no_model_cost_available",
            integration = integration,
            platform = platform_tag,
        );
        return;
    };

    let tokens = ai::UsedTokens::from_attributes(attributes);
    let Some(costs) = ai::calculate_costs(model_cost, tokens, integration, platform_tag) else {
        return;
    };

    // Overwrite all values, the attributes should reflect the values we used to calculate the total.
    attributes.insert_value(GEN_AI__COST__INPUT_TOKENS, costs.input);
    attributes.insert_value(
        GEN_AI__COST__CACHE_READ__INPUT_TOKENS,
        costs.cache_read_input,
    );
    attributes.insert_value(
        GEN_AI__COST__CACHE_CREATION__INPUT_TOKENS,
        costs.cache_creation_input,
    );

    attributes.insert_value(GEN_AI__COST__OUTPUT_TOKENS, costs.output);
    attributes.insert_value(
        GEN_AI__COST__REASONING__OUTPUT_TOKENS,
        costs.reasoning_output,
    );

    attributes.insert_value(GEN_AI__COST__TOTAL_TOKENS, costs.total());
}

/// Records a tool result's UTF-8 byte length, preserving SDK-provided sizes.
fn normalize_tool_call_result_size(attributes: &mut impl AttributesLike) {
    if extract_string_value(attributes, GEN_AI__OPERATION__TYPE) != Some("tool") {
        return;
    }

    let has_valid_size = matches!(
        attributes.get_value(GEN_AI__TOOL__CALL__RESULT__SIZE),
        Some(Value::U64(_)) | Some(Value::I64(0..))
    );

    if has_valid_size {
        return;
    }

    let Some(result) = extract_string_value(attributes, GEN_AI__TOOL__CALL__RESULT) else {
        return;
    };

    let size = result.len() as i64;
    attributes.insert_value(GEN_AI__TOOL__CALL__RESULT__SIZE, size);
}

fn extract_string_value<'a>(attributes: &'a impl AttributesLike, key: &str) -> Option<&'a str> {
    attributes.get_value(key).and_then(|v| v.as_str())
}

/// Copies the string attribute `source` to `target` if `target` has no value.
fn default_to_attribute(attributes: &mut impl AttributesLike, target: &str, source: &str) {
    if attributes.get_value(target).is_some() {
        return;
    }

    if let Some(value) = extract_string_value(attributes, source).filter(|v| !v.is_empty()) {
        let value = value.to_owned();
        attributes.insert_value(target, value);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use relay_event_schema::protocol::Attributes;
    use relay_protocol::{Empty, assert_annotated_snapshot};

    use crate::{ModelCostV2, ModelMetadataEntry};

    use super::*;

    macro_rules! attributes {
        ($($key:expr => $value:expr),* $(,)?) => {
            Attributes::from([
                $(($key.into(), Annotated::new($value.into())),)*
            ])
        };
    }

    fn model_metadata() -> ModelMetadata {
        ModelMetadata {
            version: 1,
            models: HashMap::from([
                (
                    "claude-2.1".parse().unwrap(),
                    ModelMetadataEntry {
                        costs: Some(ModelCostV2 {
                            input_per_token: 0.01,
                            output_per_token: 0.02,
                            output_reasoning_per_token: 0.03,
                            input_cached_per_token: 0.04,
                            input_cache_write_per_token: 0.0,
                        }),
                        context_size: None,
                    },
                ),
                (
                    "gpt4-21-04".parse().unwrap(),
                    ModelMetadataEntry {
                        costs: Some(ModelCostV2 {
                            input_per_token: 0.09,
                            output_per_token: 0.05,
                            output_reasoning_per_token: 0.0,
                            input_cached_per_token: 0.0,
                            input_cache_write_per_token: 0.0,
                        }),
                        context_size: None,
                    },
                ),
            ]),
        }
    }

    fn model_metadata_with_context_size() -> ModelMetadata {
        ModelMetadata {
            version: 1,
            models: HashMap::from([(
                "claude-2.1".parse().unwrap(),
                ModelMetadataEntry {
                    costs: Some(ModelCostV2 {
                        input_per_token: 0.01,
                        output_per_token: 0.02,
                        output_reasoning_per_token: 0.03,
                        input_cached_per_token: 0.04,
                        input_cache_write_per_token: 0.0,
                    }),
                    context_size: Some(100_000),
                },
            )]),
        }
    }

    #[test]
    fn test_normalize_ai_type_fallback() {
        for model_key in [
            None,
            Some(GEN_AI__REQUEST__MODEL),
            Some(GEN_AI__RESPONSE__MODEL),
        ] {
            let mut attributes = attributes! {
                "gen_ai.operation.name" => "embeddings".to_owned(),
            };
            if let Some(key) = model_key {
                attributes.insert(key, "gpt-4".to_owned());
            }
            let mut attributes = Annotated::new(attributes);

            normalize_ai(&mut attributes, SpanFields::default(), None, None);

            assert_eq!(
                attributes
                    .value()
                    .unwrap()
                    .get_value(GEN_AI__OPERATION__TYPE)
                    .and_then(|v| v.as_str()),
                Some(if model_key.is_some() {
                    "ai_client"
                } else {
                    "other"
                }),
            );
        }
    }

    #[test]
    fn test_normalize_ai_all_tokens() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.usage.input_tokens" => 1000,
            "gen_ai.usage.output_tokens" => 2000,
            "gen_ai.usage.reasoning.output_tokens" => 1000,
            "gen_ai.usage.cache_read.input_tokens" => 500,
            "gen_ai.request.model" => "claude-2.1".to_owned(),
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_secs(1)),
            Some(&model_metadata()),
        );

        assert_annotated_snapshot!(attributes, @r#"
        {
          "gen_ai.cost.cache_creation.input_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.cache_read.input_tokens": {
            "type": "double",
            "value": 20.0
          },
          "gen_ai.cost.input_tokens": {
            "type": "double",
            "value": 25.0
          },
          "gen_ai.cost.output_tokens": {
            "type": "double",
            "value": 50.0
          },
          "gen_ai.cost.reasoning.output_tokens": {
            "type": "double",
            "value": 30.0
          },
          "gen_ai.cost.total_tokens": {
            "type": "double",
            "value": 75.0
          },
          "gen_ai.operation.type": {
            "type": "string",
            "value": "ai_client"
          },
          "gen_ai.request.model": {
            "type": "string",
            "value": "claude-2.1"
          },
          "gen_ai.response.model": {
            "type": "string",
            "value": "claude-2.1"
          },
          "gen_ai.response.tokens_per_second": {
            "type": "double",
            "value": 2000.0
          },
          "gen_ai.usage.cache_read.input_tokens": {
            "type": "integer",
            "value": 500
          },
          "gen_ai.usage.input_tokens": {
            "type": "integer",
            "value": 1000
          },
          "gen_ai.usage.output_tokens": {
            "type": "integer",
            "value": 2000
          },
          "gen_ai.usage.reasoning.output_tokens": {
            "type": "integer",
            "value": 1000
          },
          "gen_ai.usage.total_tokens": {
            "type": "double",
            "value": 3000.0
          }
        }
        "#);
    }

    #[test]
    fn test_normalize_ai_basic_tokens() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.usage.input_tokens" => 1000,
            "gen_ai.usage.output_tokens" => 2000,
            "gen_ai.request.model" => "gpt4-21-04".to_owned(),
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_millis(500)),
            Some(&model_metadata()),
        );

        assert_annotated_snapshot!(attributes, @r#"
        {
          "gen_ai.cost.cache_creation.input_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.cache_read.input_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.input_tokens": {
            "type": "double",
            "value": 90.0
          },
          "gen_ai.cost.output_tokens": {
            "type": "double",
            "value": 100.0
          },
          "gen_ai.cost.reasoning.output_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.total_tokens": {
            "type": "double",
            "value": 190.0
          },
          "gen_ai.operation.type": {
            "type": "string",
            "value": "ai_client"
          },
          "gen_ai.request.model": {
            "type": "string",
            "value": "gpt4-21-04"
          },
          "gen_ai.response.model": {
            "type": "string",
            "value": "gpt4-21-04"
          },
          "gen_ai.response.tokens_per_second": {
            "type": "double",
            "value": 4000.0
          },
          "gen_ai.usage.input_tokens": {
            "type": "integer",
            "value": 1000
          },
          "gen_ai.usage.output_tokens": {
            "type": "integer",
            "value": 2000
          },
          "gen_ai.usage.total_tokens": {
            "type": "double",
            "value": 3000.0
          }
        }
        "#);
    }

    #[test]
    fn test_normalize_ai_basic_tokens_no_duration_no_cost() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.usage.input_tokens" => 1000,
            "gen_ai.usage.output_tokens" => 2000,
            "gen_ai.request.model" => "unknown".to_owned(),
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::ZERO),
            Some(&model_metadata()),
        );

        assert_annotated_snapshot!(attributes, @r#"
        {
          "gen_ai.operation.type": {
            "type": "string",
            "value": "ai_client"
          },
          "gen_ai.request.model": {
            "type": "string",
            "value": "unknown"
          },
          "gen_ai.response.model": {
            "type": "string",
            "value": "unknown"
          },
          "gen_ai.usage.input_tokens": {
            "type": "integer",
            "value": 1000
          },
          "gen_ai.usage.output_tokens": {
            "type": "integer",
            "value": 2000
          },
          "gen_ai.usage.total_tokens": {
            "type": "double",
            "value": 3000.0
          }
        }
        "#);
    }

    #[test]
    fn test_normalize_ai_does_not_overwrite() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.usage.input_tokens" => 1000,
            "gen_ai.usage.output_tokens" => 2000,
            "gen_ai.request.model" => "gpt4".to_owned(),
            "gen_ai.response.model" => "gpt4-21-04".to_owned(),

            "gen_ai.cost.input_tokens" => 999.0,
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_millis(500)),
            Some(&model_metadata()),
        );

        assert_annotated_snapshot!(attributes, @r#"
        {
          "gen_ai.cost.cache_creation.input_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.cache_read.input_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.input_tokens": {
            "type": "double",
            "value": 90.0
          },
          "gen_ai.cost.output_tokens": {
            "type": "double",
            "value": 100.0
          },
          "gen_ai.cost.reasoning.output_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.total_tokens": {
            "type": "double",
            "value": 190.0
          },
          "gen_ai.operation.type": {
            "type": "string",
            "value": "ai_client"
          },
          "gen_ai.request.model": {
            "type": "string",
            "value": "gpt4"
          },
          "gen_ai.response.model": {
            "type": "string",
            "value": "gpt4-21-04"
          },
          "gen_ai.response.tokens_per_second": {
            "type": "double",
            "value": 4000.0
          },
          "gen_ai.usage.input_tokens": {
            "type": "integer",
            "value": 1000
          },
          "gen_ai.usage.output_tokens": {
            "type": "integer",
            "value": 2000
          },
          "gen_ai.usage.total_tokens": {
            "type": "double",
            "value": 3000.0
          }
        }
        "#);
    }

    #[test]
    fn test_normalize_ai_preserves_costs() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.usage.input_tokens" => 1000,
            "gen_ai.usage.output_tokens" => 2000,
            "gen_ai.request.model" => "gpt4-21-04".to_owned(),

            "gen_ai.usage.total_tokens" => 1337,

            "gen_ai.cost.input_tokens" => 99.0,
            "gen_ai.cost.output_tokens" => 99.0,
            "gen_ai.cost.total_tokens" => 123.0,

            "gen_ai.response.tokens_per_second" => 42.0,
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_millis(500)),
            Some(&model_metadata()),
        );

        assert_annotated_snapshot!(attributes, @r#"
        {
          "gen_ai.cost.input_tokens": {
            "type": "double",
            "value": 99.0
          },
          "gen_ai.cost.output_tokens": {
            "type": "double",
            "value": 99.0
          },
          "gen_ai.cost.total_tokens": {
            "type": "double",
            "value": 123.0
          },
          "gen_ai.operation.type": {
            "type": "string",
            "value": "ai_client"
          },
          "gen_ai.request.model": {
            "type": "string",
            "value": "gpt4-21-04"
          },
          "gen_ai.response.model": {
            "type": "string",
            "value": "gpt4-21-04"
          },
          "gen_ai.response.tokens_per_second": {
            "type": "double",
            "value": 4000.0
          },
          "gen_ai.usage.input_tokens": {
            "type": "integer",
            "value": 1000
          },
          "gen_ai.usage.output_tokens": {
            "type": "integer",
            "value": 2000
          },
          "gen_ai.usage.total_tokens": {
            "type": "integer",
            "value": 1337
          }
        }
        "#);
    }

    #[test]
    fn test_normalize_ai_no_ai_attributes() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.usage.input_tokens" => 1000,
            "gen_ai.usage.output_tokens" => 2000,
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_millis(500)),
            Some(&model_metadata()),
        );

        assert_annotated_snapshot!(&mut attributes, @r#"
        {
          "gen_ai.usage.input_tokens": {
            "type": "integer",
            "value": 1000
          },
          "gen_ai.usage.output_tokens": {
            "type": "integer",
            "value": 2000
          }
        }
        "#);
    }

    #[test]
    fn test_normalize_ai_no_ai_indicator_attribute() {
        let mut attributes = Annotated::new(attributes! {
            "foo" => 123,
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_millis(500)),
            Some(&model_metadata()),
        );

        assert_annotated_snapshot!(&mut attributes, @r#"
        {
          "foo": {
            "type": "integer",
            "value": 123
          }
        }
        "#);
    }

    #[test]
    fn test_normalize_ai_empty() {
        let mut attributes = Annotated::<Attributes>::empty();

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_millis(500)),
            Some(&model_metadata()),
        );

        assert!(attributes.is_empty());
    }

    #[test]
    fn test_context_utilization_with_total_tokens() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.usage.input_tokens" => 30000,
            "gen_ai.usage.output_tokens" => 12000,
            "gen_ai.request.model" => "claude-2.1".to_owned(),
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_secs(1)),
            Some(&model_metadata_with_context_size()),
        );

        assert_annotated_snapshot!(attributes, @r#"
        {
          "gen_ai.context.utilization": {
            "type": "double",
            "value": 0.42
          },
          "gen_ai.context.window_size": {
            "type": "integer",
            "value": 100000
          },
          "gen_ai.cost.cache_creation.input_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.cache_read.input_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.input_tokens": {
            "type": "double",
            "value": 300.0
          },
          "gen_ai.cost.output_tokens": {
            "type": "double",
            "value": 240.0
          },
          "gen_ai.cost.reasoning.output_tokens": {
            "type": "double",
            "value": 0.0
          },
          "gen_ai.cost.total_tokens": {
            "type": "double",
            "value": 540.0
          },
          "gen_ai.operation.type": {
            "type": "string",
            "value": "ai_client"
          },
          "gen_ai.request.model": {
            "type": "string",
            "value": "claude-2.1"
          },
          "gen_ai.response.model": {
            "type": "string",
            "value": "claude-2.1"
          },
          "gen_ai.response.tokens_per_second": {
            "type": "double",
            "value": 12000.0
          },
          "gen_ai.usage.input_tokens": {
            "type": "integer",
            "value": 30000
          },
          "gen_ai.usage.output_tokens": {
            "type": "integer",
            "value": 12000
          },
          "gen_ai.usage.total_tokens": {
            "type": "double",
            "value": 42000.0
          }
        }
        "#);
    }

    #[test]
    fn test_context_utilization_no_context_size() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.usage.input_tokens" => 1000,
            "gen_ai.usage.output_tokens" => 2000,
            "gen_ai.request.model" => "claude-2.1".to_owned(),
        });

        // model_metadata() has no context_size set.
        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_secs(1)),
            Some(&model_metadata()),
        );

        let attrs = attributes.value().unwrap();
        assert!(attrs.get_value("gen_ai.context.window_size").is_none());
        assert!(attrs.get_value("gen_ai.context.utilization").is_none());
    }

    #[test]
    fn test_context_utilization_no_total_tokens() {
        // Only context_size is available, but no token counts at all.
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.request.model" => "claude-2.1".to_owned(),
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_secs(1)),
            Some(&model_metadata_with_context_size()),
        );

        let attrs = attributes.value().unwrap();
        // window_size should still be set even without tokens.
        assert_eq!(
            attrs
                .get_value("gen_ai.context.window_size")
                .unwrap()
                .as_f64(),
            Some(100_000.0)
        );
        // But utilization cannot be computed without total_tokens.
        assert!(attrs.get_value("gen_ai.context.utilization").is_none());
    }

    #[test]
    fn test_context_utilization_unknown_model() {
        let mut attributes = Annotated::new(attributes! {
            "gen_ai.operation.type" => "ai_client".to_owned(),
            "gen_ai.usage.input_tokens" => 1000,
            "gen_ai.usage.output_tokens" => 2000,
            "gen_ai.request.model" => "unknown-model".to_owned(),
        });

        normalize_ai(
            &mut attributes,
            SpanFields::default(),
            Some(Duration::from_secs(1)),
            Some(&model_metadata_with_context_size()),
        );

        let attrs = attributes.value().unwrap();
        assert!(attrs.get_value("gen_ai.context.window_size").is_none());
        assert!(attrs.get_value("gen_ai.context.utilization").is_none());
    }
}

use relay_event_schema::processor::{
    ProcessValue, ProcessingResult, ProcessingState, Processor, process_value,
};
use relay_event_schema::protocol::HeaderName;
use relay_protocol::{Annotated, Meta, Value};

struct RecordingProcessor(Vec<String>);

impl Processor for RecordingProcessor {
    fn process_value(
        &mut self,
        value: &mut Value,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        self.0.push(format!("process_value({})", state.path()));
        self.0.push("before_process_child_values".to_owned());
        value.process_child_values(self, state)?;
        self.0.push("after_process_child_values".to_owned());
        Ok(())
    }

    fn process_string(
        &mut self,
        _value: &mut String,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        self.0.push(format!("process_string({})", state.path()));
        Ok(())
    }

    fn process_header_name(
        &mut self,
        value: &mut HeaderName,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        self.0
            .push(format!("process_header_name({})", state.path()));
        self.0.push("before_process_child_values".to_owned());
        value.process_child_values(self, state)?;
        self.0.push("after_process_child_values".to_owned());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use relay_event_schema::processor::process_fields;
    use relay_event_schema::protocol::{Event, EventField};

    use super::*;

    #[test]
    fn test_process_fields_visits_only_selected_fields() {
        let mut event = Annotated::<Event>::from_json(
            r#"{"transaction":"checkout","user":{"email":"alice@example.com"}}"#,
        )
        .unwrap();

        for (fields, expected) in [
            (EventField::User.into(), "process_string(user.email)"),
            (!EventField::User, "process_string(transaction)"),
        ] {
            let mut processor = RecordingProcessor(vec![]);
            process_fields(&mut event, &mut processor, ProcessingState::root(), fields).unwrap();
            assert_eq!(processor.0, [expected]);
        }
    }

    #[test]
    fn test_enums_processor_calls() {
        let mut processor = RecordingProcessor(vec![]);

        let mut value = Annotated::new(Value::String("hi".to_owned()));
        process_value(
            &mut value,
            &mut processor,
            &ProcessingState::root().enter_borrowed("foo", None, None),
        )
        .unwrap();

        // Assert that calling `process_child_values` does not recurse. This is surprising and slightly
        // undesirable for processors, but not a big deal and easy to implement.
        assert_eq!(
            processor.0,
            &[
                "process_value(foo)",
                "before_process_child_values",
                "after_process_child_values",
                "process_string(foo)"
            ]
        );
    }

    #[test]
    fn test_simple_newtype() {
        let mut processor = RecordingProcessor(vec![]);

        let mut value = Annotated::new(HeaderName::new("hi"));
        process_value(
            &mut value,
            &mut processor,
            &ProcessingState::root().enter_borrowed("foo", None, None),
        )
        .unwrap();

        // Assert that calling `process_child_values` does not recurse. This is surprising and slightly
        // undesirable for processors, but not a big deal and easy to implement.
        assert_eq!(
            processor.0,
            &[
                "process_header_name(foo)",
                "before_process_child_values",
                "after_process_child_values",
                "process_string(foo)"
            ]
        );
    }
}

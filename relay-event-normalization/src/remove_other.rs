use relay_event_schema::processor::{
    EnumSet, ProcessFields, ProcessValue, ProcessingResult, ProcessingState, Processor,
};
use relay_event_schema::protocol::{Breadcrumb, BreadcrumbField, Event, EventField};
use relay_protocol::{Annotated, ErrorKind, Meta, Object, Value};

/// Replace remaining values and their metadata with invalid attribute errors.
fn create_errors(other: &mut Object<Value>) {
    for value in other.values_mut() {
        *value = Annotated::from_error(ErrorKind::InvalidAttribute, None);
    }
}

/// Removes unknown, internal and deprecated fields from a payload.
pub struct RemoveOtherProcessor;

impl RemoveOtherProcessor {
    /// Report unknown top-level fields and remove nested ones in the selected fields.
    pub fn process_event_fields(
        &mut self,
        event: &mut Event,
        state: &ProcessingState<'_>,
        mut fields: EnumSet<EventField>,
    ) -> ProcessingResult {
        // Handle top-level keys here so process_other cannot clear their errors.
        if fields.remove(EventField::Other) {
            // Silently drop Sentry internal and known legacy attributes.
            for key in [
                "metadata",
                "hashes",
                "applecrashreport",
                "device",
                "repos",
                "query",
            ] {
                event.other.remove(key);
            }
            create_errors(&mut event.other);
        }

        event.process_fields(self, state, fields)
    }
}

impl Processor for RemoveOtherProcessor {
    fn process_other(
        &mut self,
        other: &mut Object<Value>,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        // Drop unknown attributes at all levels without error messages, unless `retain = "true"`
        // was specified explicitly on the field.
        if !state.attrs().retain {
            other.clear();
        }

        Ok(())
    }

    fn process_breadcrumb(
        &mut self,
        breadcrumb: &mut Breadcrumb,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        create_errors(&mut breadcrumb.other);
        breadcrumb.process_fields(self, state, !BreadcrumbField::Other)
    }

    fn process_event(
        &mut self,
        event: &mut Event,
        _meta: &mut Meta,
        state: &ProcessingState<'_>,
    ) -> ProcessingResult {
        self.process_event_fields(event, state, EnumSet::all())
    }
}

#[cfg(test)]
mod tests {
    use relay_event_schema::processor::process_value;
    use relay_event_schema::protocol::{Context, Contexts, DebugImage, OsContext, User, Values};
    use relay_protocol::{Empty, FromValue, get_value};
    use similar_asserts::assert_eq;

    use super::*;

    #[test]
    fn test_other_only_when_selected() {
        let mut event = Annotated::<Event>::from_json(r#"{"unknown":42,"user":{"custom":23}}"#)
            .unwrap()
            .into_value()
            .unwrap();
        let state = ProcessingState::root();

        RemoveOtherProcessor
            .process_event_fields(&mut event, state, EventField::User.into())
            .unwrap();
        assert!(event.user.value().unwrap().other.is_empty());
        assert_eq!(event.other["unknown"], Annotated::new(Value::I64(42)));

        RemoveOtherProcessor
            .process_event_fields(&mut event, state, EventField::Other.into())
            .unwrap();
        assert_eq!(
            event.other["unknown"],
            Annotated::from_error(ErrorKind::InvalidAttribute, None)
        );
    }

    #[test]
    fn test_remove_legacy_attributes() {
        let mut event = Annotated::new(Event {
            other: {
                let mut other = Object::new();
                other.insert("applecrashreport".to_owned(), Value::U64(42).into());
                other.insert("device".to_owned(), Value::U64(42).into());
                other.insert("repos".to_owned(), Value::U64(42).into());
                other.insert("query".to_owned(), Value::U64(42).into());
                other
            },
            ..Default::default()
        });

        process_value(
            &mut event,
            &mut RemoveOtherProcessor,
            ProcessingState::root(),
        )
        .unwrap();

        assert!(event.value().unwrap().other.is_empty());
    }

    #[test]
    fn test_remove_unknown_attributes() {
        let mut event = Annotated::new(Event {
            other: {
                let mut other = Object::new();
                other.insert("foo".to_owned(), Value::U64(42).into());
                other.insert("bar".to_owned(), Value::U64(42).into());
                other
            },
            ..Default::default()
        });

        process_value(
            &mut event,
            &mut RemoveOtherProcessor,
            ProcessingState::root(),
        )
        .unwrap();

        let other = &event.value().unwrap().other;
        assert_eq!(
            *other.get("foo").unwrap(),
            Annotated::from_error(ErrorKind::InvalidAttribute, None)
        );
        assert_eq!(
            *other.get("bar").unwrap(),
            Annotated::from_error(ErrorKind::InvalidAttribute, None)
        );
    }

    #[test]
    fn test_remove_nested_other() {
        let mut event = Annotated::new(Event {
            user: Annotated::from(User {
                other: {
                    let mut other = Object::new();
                    other.insert("foo".to_owned(), Value::U64(42).into());
                    other.insert("bar".to_owned(), Value::U64(42).into());
                    other
                },
                ..Default::default()
            }),
            ..Default::default()
        });

        process_value(
            &mut event,
            &mut RemoveOtherProcessor,
            ProcessingState::root(),
        )
        .unwrap();

        assert!(get_value!(event.user!).other.is_empty());
    }

    #[test]
    fn test_remove_enum_fallback_variant() {
        let mut debug_image = Annotated::new(DebugImage::Other({
            let mut other = Object::new();
            other.insert("foo".to_owned(), Value::U64(42).into());
            other.insert("bar".to_owned(), Value::U64(42).into());
            other
        }));

        process_value(
            &mut debug_image,
            &mut RemoveOtherProcessor,
            ProcessingState::root(),
        )
        .unwrap();

        assert!(debug_image.is_empty());
    }

    #[test]
    fn test_retain_context_other() {
        let mut os = OsContext::default();
        os.other
            .insert("foo".to_owned(), Annotated::from(Value::U64(42)));

        let mut contexts = Contexts::new();
        contexts.insert("renamed".to_owned(), Context::Os(Box::new(os)));

        let mut event = Annotated::new(Event {
            contexts: Annotated::new(contexts.clone()),
            ..Default::default()
        });

        process_value(
            &mut event,
            &mut RemoveOtherProcessor,
            ProcessingState::root(),
        )
        .unwrap();

        assert_eq!(get_value!(event.contexts!).0, contexts.0);
    }

    #[test]
    fn test_breadcrumb_errors() {
        let mut event = Annotated::new(Event {
            breadcrumbs: Annotated::new(Values::new(vec![Annotated::new(Breadcrumb {
                other: {
                    let mut other = Object::new();
                    other.insert("foo".to_owned(), Value::U64(42).into());
                    other.insert("bar".to_owned(), Value::U64(42).into());
                    other
                },
                ..Breadcrumb::default()
            })])),
            ..Default::default()
        });

        process_value(
            &mut event,
            &mut RemoveOtherProcessor,
            ProcessingState::root(),
        )
        .unwrap();

        let other = &event
            .value()
            .unwrap()
            .breadcrumbs
            .value()
            .unwrap()
            .values
            .value()
            .unwrap()[0]
            .value()
            .unwrap()
            .other;

        assert_eq!(
            *other.get("foo").unwrap(),
            Annotated::from_error(ErrorKind::InvalidAttribute, None)
        );
        assert_eq!(
            *other.get("bar").unwrap(),
            Annotated::from_error(ErrorKind::InvalidAttribute, None)
        );
    }

    #[test]
    fn test_scrape_attempts() {
        let json = serde_json::json!({
            "scraping_attempts": [
                {"status": "not_attempted", "url": "http://example.com/embedded.js"},
                {"status": "not_attempted", "url": "http://example.com/embedded.js.map"},
            ]
        });

        let mut event = Event::from_value(json.into());
        process_value(
            &mut event,
            &mut RemoveOtherProcessor,
            ProcessingState::root(),
        )
        .unwrap();
        assert!(event.value().unwrap().other.is_empty());
    }
}

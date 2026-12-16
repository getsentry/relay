use relay_browser_reporting::coop::{Body, ReportType};
use relay_browser_reporting::{Disposition, SourceFile};
use relay_conventions::{attributes::*, interpolate};
use relay_event_schema::protocol::{Attributes, OurLog, OurLogLevel};

use crate::browser_report_to_sentry::attributes::*;

fn create_message(body: &Body) -> String {
    let policy = &body.effective_policy;

    match (&body.ty, &body.property, &body.disposition) {
        (
            ReportType::NavigationToResponse | ReportType::NavigationFromResponse,
            _,
            Disposition::Enforce,
        ) => format!("COOP '{policy}' loaded a page in a new browsing context group"),
        (
            ReportType::NavigationToResponse | ReportType::NavigationFromResponse,
            _,
            Disposition::Reporting,
        ) => format!(
            "COOP '{policy}' would have loaded a page in a new browsing context group, but did not due to report-only configuration"
        ),
        (_, Some(property), Disposition::Enforce) => {
            format!("COOP '{policy}' blocked access to '{property}'")
        }
        (_, Some(property), Disposition::Reporting) => format!(
            "COOP '{policy}' would have blocked access to '{property}', but did not due to report-only configuration"
        ),
        // Branch only reached if browser doesn't follow spec.
        (ty, _, _) => format!("COOP '{policy}' violation ({ty})"),
    }
}

pub fn create_log_from_coop_body(body: Body, mut attributes: Attributes) -> OurLog {
    let message = create_message(&body);

    let Body {
        ty,
        disposition,
        effective_policy,
        property,
        previous_response_url,
        next_response_url,
        opener_url,
        openee_url,
        initial_popup_url,
        other_document_url,
        referrer,
        source_file,
    } = body;

    if !matches!(disposition, Disposition::Unknown(_)) {
        add_attribute!(
            attributes,
            BROWSER__REPORT__REPORT_ONLY,
            disposition == Disposition::Reporting
        );
    }
    add_string_attribute!(attributes, BROWSER__REPORT__COOP__TYPE, ty);
    add_string_attribute!(
        attributes,
        BROWSER__REPORT__COOP__EFFECTIVE_POLICY,
        effective_policy
    );

    for (key, value) in [
        (BROWSER__REPORT__COOP__PROPERTY, property),
        (
            BROWSER__REPORT__COOP__PREVIOUS_RESPONSE_URL,
            previous_response_url,
        ),
        (BROWSER__REPORT__COOP__NEXT_RESPONSE_URL, next_response_url),
        (BROWSER__REPORT__COOP__OPENER_URL, opener_url),
        (BROWSER__REPORT__COOP__OPENEE_URL, openee_url),
        (BROWSER__REPORT__COOP__INITIAL_POPUP_URL, initial_popup_url),
        (
            BROWSER__REPORT__COOP__OTHER_DOCUMENT_URL,
            other_document_url,
        ),
    ] {
        if let Some(value) = value {
            add_string_attribute!(attributes, key, value);
        }
    }

    if let Some(SourceFile {
        source_file,
        column_number,
        line_number,
    }) = source_file
    {
        add_string_attribute!(attributes, CODE__FILE__PATH, source_file);
        if let Some(column_number) = column_number {
            add_attribute!(attributes, CODE__COLUMN__NUMBER, column_number as i64);
        }
        if let Some(line_number) = line_number {
            add_attribute!(attributes, CODE__LINE__NUMBER, line_number as i64);
        }
    }

    if let Some(referrer) = referrer
        && !referrer.is_empty()
    {
        let referrer_key = interpolate::http__request__header__key("referer");
        add_attribute!(attributes, referrer_key, vec![referrer]);
    }

    OurLog {
        body: message.into(),
        level: OurLogLevel::Warn.into(),
        attributes: attributes.into(),
        ..Default::default()
    }
}

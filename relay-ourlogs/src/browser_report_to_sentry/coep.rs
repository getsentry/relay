use relay_browser_reporting::Disposition;
use relay_browser_reporting::coep::{Body, ReportType};
use relay_event_schema::protocol::{Attributes, OurLog, OurLogLevel};

use crate::browser_report_to_sentry::attributes::*;
use crate::browser_report_to_sentry::url_for_message;

fn create_message(body: &Body) -> String {
    let Body {
        ty,
        blocked_url,
        destination,
        disposition,
    } = body;

    let resource = match ty {
        ReportType::Navigation => "a frame",
        ReportType::WorkerInitialization => "a worker",
        _ => destination.as_deref().unwrap_or("a resource"),
    };

    let url = url_for_message(blocked_url);

    match disposition {
        Disposition::Enforce => format!("COEP blocked {resource} from '{url}'"),
        Disposition::Reporting => format!(
            "COEP would have blocked {resource} from '{url}', but did not due to report-only configuration"
        ),
        // Branch only reached if browser doesn't follow spec.
        Disposition::Unknown(_) => format!("COEP violation for {resource} from '{url}'"),
    }
}

pub fn create_log_from_coep_body(body: Body, mut attributes: Attributes) -> OurLog {
    let message = create_message(&body);

    let Body {
        ty,
        blocked_url,
        destination,
        disposition,
    } = body;

    if !matches!(disposition, Disposition::Unknown(_)) {
        add_attribute!(
            attributes,
            BROWSER__REPORT__REPORT_ONLY,
            disposition == Disposition::Reporting
        );
    }
    add_string_attribute!(attributes, BROWSER__REPORT__COEP__TYPE, ty);
    add_string_attribute!(attributes, BROWSER__REPORT__BLOCKED_URL, blocked_url);
    if let Some(destination) = destination {
        add_string_attribute!(attributes, BROWSER__REPORT__DESTINATION, destination);
    }

    OurLog {
        body: message.into(),
        level: OurLogLevel::Warn.into(),
        attributes: attributes.into(),
        ..Default::default()
    }
}

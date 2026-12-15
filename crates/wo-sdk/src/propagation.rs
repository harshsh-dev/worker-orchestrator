use std::collections::HashMap;

use opentelemetry::{Context, global};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// W3C trace headers for the current `tracing` span (empty if tracing is not exported).
pub fn current_headers() -> HashMap<String, String> {
    let cx = tracing::Span::current().context();
    let mut carrier = HashMap::new();
    global::get_text_map_propagator(|p| p.inject_context(&cx, &mut carrier));
    carrier
}

pub fn context_from_traceparent(traceparent: &str) -> Context {
    let carrier = HashMap::from([("traceparent".to_owned(), traceparent.to_owned())]);
    global::get_text_map_propagator(|p| p.extract(&carrier))
}

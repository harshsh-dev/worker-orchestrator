//! Telemetry setup shared by every binary: structured logs, and OpenTelemetry traces and
//! logs exported over OTLP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
//!
//! W3C trace context is installed as the global propagator, so trace ids flow through
//! HTTP headers and task metadata.

use std::collections::HashMap;
use std::time::Duration;

use opentelemetry::propagation::TextMapCompositePropagator;
use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
use opentelemetry::{Context, global};
use opentelemetry_appender_tracing::layer::{OpenTelemetryTracingBridge, TracingSpanAttributes};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::{self, BatchLogProcessor, SdkLoggerProvider};
use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
use opentelemetry_sdk::trace::{self, BatchSpanProcessor, SdkTracerProvider};
use tracing::{Level, Metadata};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::layer::{self, Filter};
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

/// Target of the log lines that make up a workflow's history. There are several per
/// activity, so below `warn` they are only exported, not printed.
pub const HISTORY: &str = "wo::history";

/// Span fields copied to every exported log line written inside the span, so that all
/// logs of a workflow or an activity can be found, including those of handlers.
const LOG_FIELDS: [&str; 5] = [
    "workflow.id",
    "task.id",
    "activity",
    "attempt",
    "task.queue",
];

/// The SDK's defaults (2,048 entries, sent every 1 to 5 s) drop most of a burst of
/// thousands of workflows. A short delay also loses less when a process is killed.
const QUEUE: usize = 65_536;
const BATCH: usize = 2_048;
const DELAY_MS: u64 = 200;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn delay(name: &str) -> Duration {
    Duration::from_millis(env_or(name, DELAY_MS))
}

/// Keeps the providers alive; flushes spans and logs on drop.
pub struct TelemetryGuard {
    provider: Option<SdkTracerProvider>,
    logs: Option<SdkLoggerProvider>,
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take()
            && let Err(err) = provider.shutdown()
        {
            eprintln!("telemetry shutdown failed: {err}");
        }
        if let Some(logs) = self.logs.take()
            && let Err(err) = logs.shutdown()
        {
            eprintln!("log export shutdown failed: {err}");
        }
    }
}

/// Initialises logging and tracing. Must be called inside a Tokio runtime.
///
/// - `RUST_LOG` controls the log filter (default `info`).
/// - `LOG_FORMAT=json` switches logs to JSON lines.
/// - `OTEL_EXPORTER_OTLP_ENDPOINT` (e.g. `http://otel-collector:4317`) enables export of
///   traces, and of logs: every warning, and the rest for sampled traces only.
/// - `OTEL_SERVICE_NAME` overrides `service_name`.
pub fn init(service_name: &str) -> TelemetryGuard {
    global::set_text_map_propagator(TextMapCompositePropagator::new(vec![
        Box::new(TraceContextPropagator::new()),
        Box::new(BaggagePropagator::new()),
    ]));

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt = if std::env::var("LOG_FORMAT").is_ok_and(|f| f == "json") {
        tracing_subscriber::fmt::layer()
            .json()
            .with_current_span(true)
            .boxed()
    } else {
        tracing_subscriber::fmt::layer().boxed()
    };

    let fmt = fmt.with_filter(filter_fn(|m| {
        m.target() != HISTORY || *m.level() <= Level::WARN
    }));

    let service_name =
        std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| service_name.to_owned());
    let provider = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .ok()
        .and_then(|_| build_provider(&service_name));

    let otel_layer = provider
        .as_ref()
        .map(|p| tracing_opentelemetry::layer().with_tracer(p.tracer(service_name.clone())));

    let logs = provider
        .as_ref()
        .and_then(|_| build_log_provider(&service_name));
    let logs_layer = logs.as_ref().map(|p| {
        OpenTelemetryTracingBridge::builder(p)
            .with_tracing_span_attributes(TracingSpanAttributes::allowlist(LOG_FIELDS))
            .build()
            .with_filter(ExportedLogs)
    });

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt)
        .with(otel_layer)
        .with(logs_layer)
        .init();

    if let Some(p) = &provider {
        global::set_tracer_provider(p.clone());
        tracing::info!(service = %service_name, "OTLP trace export enabled");
    }
    TelemetryGuard { provider, logs }
}

/// Logs follow the sampling of their trace, so a workflow has either both or neither and
/// a large backlog does not flood the log store. Warnings always pass.
struct ExportedLogs;

impl<S> Filter<S> for ExportedLogs {
    fn enabled(&self, meta: &Metadata<'_>, _: &layer::Context<'_, S>) -> bool {
        if meta.is_span() {
            return true; // its fields are copied to the logs inside it
        }
        if meta.target().starts_with("opentelemetry") {
            return false; // a failed export must not cause another export
        }
        *meta.level() <= Level::WARN
            || Context::map_current(|cx| {
                !cx.has_active_span() || cx.span().span_context().is_sampled()
            })
    }
}

fn build_log_provider(service_name: &str) -> Option<SdkLoggerProvider> {
    let exporter = match opentelemetry_otlp::LogExporter::builder()
        .with_tonic()
        .build()
    {
        Ok(e) => e,
        Err(err) => {
            eprintln!("OTLP log exporter disabled: {err}");
            return None;
        }
    };
    Some(
        SdkLoggerProvider::builder()
            .with_log_processor(
                BatchLogProcessor::builder(exporter)
                    .with_batch_config(
                        logs::BatchConfigBuilder::default()
                            .with_max_queue_size(env_or("OTEL_BLRP_MAX_QUEUE_SIZE", QUEUE))
                            .with_max_export_batch_size(env_or(
                                "OTEL_BLRP_MAX_EXPORT_BATCH_SIZE",
                                BATCH,
                            ))
                            .with_scheduled_delay(delay("OTEL_BLRP_SCHEDULE_DELAY"))
                            .build(),
                    )
                    .build(),
            )
            .with_resource(resource(service_name))
            .build(),
    )
}

fn resource(service_name: &str) -> Resource {
    Resource::builder()
        .with_service_name(service_name.to_owned())
        .build()
}

fn build_provider(service_name: &str) -> Option<SdkTracerProvider> {
    let exporter = match opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .build()
    {
        Ok(e) => e,
        Err(err) => {
            eprintln!("OTLP exporter disabled: {err}");
            return None;
        }
    };
    Some(
        SdkTracerProvider::builder()
            .with_span_processor(
                BatchSpanProcessor::builder(exporter)
                    .with_batch_config(
                        trace::BatchConfigBuilder::default()
                            .with_max_queue_size(env_or("OTEL_BSP_MAX_QUEUE_SIZE", QUEUE))
                            .with_max_export_batch_size(env_or(
                                "OTEL_BSP_MAX_EXPORT_BATCH_SIZE",
                                BATCH,
                            ))
                            .with_scheduled_delay(delay("OTEL_BSP_SCHEDULE_DELAY"))
                            .build(),
                    )
                    .build(),
            )
            .with_resource(resource(service_name))
            .build(),
    )
}

/// Serialises the current span's context as a W3C `traceparent` (and `tracestate`) map.
pub fn current_trace_headers() -> HashMap<String, String> {
    let cx = tracing::Span::current().context();
    let mut carrier = HashMap::new();
    global::get_text_map_propagator(|p| p.inject_context(&cx, &mut carrier));
    carrier
}

/// The current span's `traceparent`, if it is sampled into a valid trace.
pub fn current_traceparent() -> Option<String> {
    current_trace_headers().remove("traceparent")
}

/// Parses a `traceparent` into a context usable as a span parent.
pub fn context_from_traceparent(traceparent: &str) -> Context {
    let carrier = HashMap::from([("traceparent".to_owned(), traceparent.to_owned())]);
    global::get_text_map_propagator(|p| p.extract(&carrier))
}

/// Extracts a parent context from any header-like map.
pub fn context_from_headers<'a>(headers: impl IntoIterator<Item = (&'a str, &'a str)>) -> Context {
    let carrier: HashMap<String, String> = headers
        .into_iter()
        .filter(|(k, _)| {
            k.eq_ignore_ascii_case("traceparent")
                || k.eq_ignore_ascii_case("tracestate")
                || k.eq_ignore_ascii_case("baggage")
        })
        .map(|(k, v)| (k.to_ascii_lowercase(), v.to_owned()))
        .collect();
    global::get_text_map_propagator(|p| p.extract(&carrier))
}

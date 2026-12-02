# 0003. Replaces logging-bundle; log trace context by a processor and a formatter

## Context

Logs must carry the ids of the active trace. `keboola/logging-bundle` does one thing: it registers a Monolog
processor for Datadog ids, and only when the `ddtrace` extension is loaded. In an OpenTelemetry image it does
nothing.

## Decision

- This package replaces `keboola/logging-bundle` and owns the log integration.
- A Monolog processor writes `trace_id` and `span_id` (hex) into `extra` at log time. It is registered on every
  logger, not on handlers. `logs.processor: false` turns it off.
- A formatter writes them at the root of the JSON line. It never reads the active span. A `trace_id` or `span_id`
  string that another processor wrote into `extra` moves to the root too.
- The formatter is a decorator, `TraceContextFormatter`. It wraps any formatter that is a Monolog `JsonFormatter` or a
  subclass of it. The inner formatter formats the record without the ids, and the decorator adds `trace_id` and
  `span_id` before the closing brace of the JSON object, before the newline that the inner formatter appends. A record
  without ids is formatted by the inner formatter alone. For a formatter that does not override `formatBatch()`,
  `formatBatch()` gives what the inner formatter would give, with the ids at the root of each record, for the JSON
  array and for new lines, with or without pretty print. A formatter that overrides it loses its own batch shape.
- A compiler pass gives every service that has a `setFormatter()` call a configurator. It runs the configurator that
  the service had, and then wraps the formatter of the handler when the formatter is a `JsonFormatter` or a subclass
  of it. The check is `instanceof` at the time the handler is created, so the declared class of a formatter service
  does not matter. A formatter that is not a `JsonFormatter` stays, and so does a decorator.
- The bundle knows only Monolog. It names no class of another package, and it does not copy the output of one.
- `logs.decorate_json_formatter: false` turns the wrapping off. An application that needs the decorator elsewhere
  registers `TraceContextFormatter` around its formatter.
- The ids are written whenever the span context is valid (`isValid()`), unsampled spans included.
- logging-bundle gets a last release, marked as abandoned, after this package reaches 1.0.

## Why

- The OpenTelemetry specification
  [Trace Context in non-OTLP Log Formats](https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/compatibility/logging_trace_context.md)
  puts the ids at the top level of the record. A processor can write only under `extra`, so a formatter moves them.
- The package configures itself: an application gets the ids at the root without a configuration change.
- The inner formatter does all the formatting, so its constructor, its defaults, its settings and its exception
  output stay. Subclasses and formatters of an application keep their behaviour.
- A decorator needs no class of an application or of another package, so the bundle depends on Monolog only.
- The service of the formatter stays as it is for other users.
- The wrapping happens after the configurator of MonologBundle, which calls `includeStacktraces()` only on a
  `JsonFormatter` or a `LineFormatter`. It runs before the wrapping, so it sees the formatter that it configures.
- The decision is made when the handler is created, by the class of the object. A factory that returns a formatter
  of another class than it declares cannot break the logger.
- The decorator finds the closing brace of the JSON object in the output of the inner formatter. When the output is
  not a JSON object that ends in a closing brace, it is the output of the inner formatter for the original record, with
  the ids in `extra`. Pretty print is found by the line break before the brace.
- Handlers that buffer (`fingers_crossed`, `buffer`, `deduplication`) format records later, when another span or
  no span is active. A processor on a logger runs at log time. The tests log through `fingers_crossed` and
  `buffer` and flush under another span. They fail when the formatter reads the active span, and when the
  processor is on the handler that writes.
- The id of an unsampled trace still joins the log lines of several services.
- logging-bundle has no other behaviour that the package would have to take over.

## Alternatives rejected

- **Formatter only, reading the active span at format time:** wrong ids, or none, behind a buffering handler.
- **Processor only:** the ids stay under `extra`, against the specification.
- **Each application sets the formatter:** an application that misses the line has the ids under `extra`.
- **Wrap in the definition, by the declared class:** MonologBundle configures only a `JsonFormatter` or a
  `LineFormatter`, so a wrapper that is neither loses `include_stacktraces`. A factory that returns another class than
  it declares breaks the logger.
- **Swap the class of known formatters:** the bundle must know them, and it skips subclasses and custom formatters.
- **Subclasses of `JsonFormatter` that move the ids in `normalizeRecord()`:** every formatter of an application
  would have to extend one of them.
- **Write `trace_flags` as a third field:** no value while every trace is sampled. The package can add it later
  without a change in an application.
- **Extend logging-bundle:** a service would need two packages for one concern.
- **Ids only for sampled spans:** logs of unsampled requests cannot be joined.

## Date

2026-12-02

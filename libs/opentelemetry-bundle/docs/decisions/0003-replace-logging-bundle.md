# 0003. Replaces logging-bundle; log trace context by a processor and a formatter

## Context

Logs must carry the ids of the active trace. `keboola/logging-bundle` does one thing: it registers a Monolog
processor for Datadog ids, and only when the `ddtrace` extension is loaded. In an OpenTelemetry image it does
nothing.

## Decision

- This package replaces `keboola/logging-bundle` and owns the log integration.
- A Monolog processor writes `trace_id` and `span_id` (hex) into `extra` at log time. It is registered on every
  logger, not on handlers. `logs.processor: false` turns it off.
- A formatter moves them to the root of the JSON line. It never reads the active span.
- A compiler pass swaps that formatter in. It replaces every `setFormatter()` reference to a service whose class is
  exactly `Monolog\Formatter\JsonFormatter` or `Keboola\ErrorControl\Monolog\Formatter\JsonFormatter`. The
  replacement is a copy of the definition with another class: `PlainTraceContextJsonFormatter` for the first,
  `TraceContextJsonFormatter` for the second. Subclasses, other formatters and formatters built by a factory stay.
- `logs.swap_json_formatter: false` turns the swap off. The service `keboola_open_telemetry.log_formatter` stays
  for other setups.
- The formatter writes exceptions as `keboola/api-error-control` 4.2 to 5.0 do: stack traces are on by default, and
  `trace` is the trace as one string. It copies that behaviour and does not depend on the library.
- The trait `MovesTraceContextToRoot` gives the same move to a formatter that a service owns.
- The ids are written whenever the span context is valid (`isValid()`), unsampled spans included.
- logging-bundle gets a last release, marked as abandoned, after this package reaches 1.0.

## Why

- The OpenTelemetry specification
  [Trace Context in non-OTLP Log Formats](https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/compatibility/logging_trace_context.md)
  puts the ids at the top level of the record. A processor can write only under `extra`, so a formatter moves them.
- The package configures itself: an application gets the ids at the root without a configuration change.
- Each replacement has the constructor, the defaults and the exception output of the class it replaces, so only the
  ids move. With stack traces on, Monolog writes `trace` as a list and `keboola/api-error-control` as one string.
- A copy of the definition keeps its arguments and method calls. The original service stays for other users.
- Handlers that buffer (`fingers_crossed`, `buffer`, `deduplication`) format records later, when another span or
  no span is active. A processor on a logger runs at log time. The tests log through `fingers_crossed` and
  `buffer` and flush under another span. They fail when the formatter reads the active span, and when the
  processor is on the handler that writes.
- `keboola/api-error-control` 5.0.0 requires `symfony/http-foundation` and `symfony/http-kernel` `^6.0|^7.0`.
  This package also supports Symfony 8.
- The id of an unsampled trace still joins the log lines of several services.
- logging-bundle has no other behaviour that the package would have to take over.

## Alternatives rejected

- **Formatter only, reading the active span at format time:** wrong ids, or none, behind a buffering handler.
- **Processor only:** the ids stay under `extra`, against the specification.
- **Each application sets the formatter:** an application that misses the line has the ids under `extra`.
- **One replacement class for both formatters:** it changes `trace` from a list to a string for an application that
  uses Monolog's formatter with stack traces.
- **Swap subclasses too:** it drops the behaviour of the subclass.
- **Write `trace_flags` as a third field:** no value while every trace is sampled. The package can add it later
  without a change in an application.
- **Depend on `keboola/api-error-control` and extend its formatter:** blocks Symfony 8.
- **Extend logging-bundle:** a service would need two packages for one concern.
- **Ids only for sampled spans:** logs of unsampled requests cannot be joined.

## Date

2026-11-30

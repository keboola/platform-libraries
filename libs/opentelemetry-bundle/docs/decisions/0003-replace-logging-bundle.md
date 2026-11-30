# 0003. Replaces logging-bundle; log trace context by a processor and a formatter

## Context

Logs must carry the ids of the active trace. `keboola/logging-bundle` does one thing: it registers a Monolog
processor for Datadog ids, and only when the `ddtrace` extension is loaded. In an OpenTelemetry image it does
nothing.

## Decision

- This package replaces `keboola/logging-bundle` and owns the log integration.
- A Monolog processor writes `trace_id` and `span_id` (hex) into `extra` at log time. It is registered on every
  logger, not on handlers. `logs.processor: false` turns it off.
- A formatter, the service `keboola_open_telemetry.log_formatter`, moves them to the root of the JSON line. It
  never reads the active span. The service sets it on its JSON handler.
- The formatter writes exceptions as `keboola/api-error-control` 5.0 does: stack traces are on by default, and
  `trace` is the trace as one string. It copies that behaviour and does not depend on the library.
- The trait `MovesTraceContextToRoot` gives the same move to a formatter that a service owns.
- The ids are written whenever the span context is valid (`isValid()`), unsampled spans included.
- logging-bundle gets a last release, marked as abandoned, after this package reaches 1.0.

## Why

- The OpenTelemetry specification
  [Trace Context in non-OTLP Log Formats](https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/compatibility/logging_trace_context.md)
  puts the ids at the top level of the record. A processor can write only under `extra`, so a formatter moves them.
- Handlers that buffer (`fingers_crossed`, `buffer`, `deduplication`) format records later, when another span or
  no span is active. A processor on a logger runs at log time. The tests log through `fingers_crossed` and
  `buffer` and flush under another span. They fail when the formatter reads the active span, and when the
  processor is on the handler that writes.
- `keboola/api-error-control` 5.0.0 requires `symfony/http-foundation` and `symfony/http-kernel` `^6.0|^7.0`.
  This package also supports Symfony 8.
- In Monolog 3.0.0, `JsonFormatter` formats a JSON batch without `normalizeRecord()`; 3.13.0 calls it. The trait
  overrides `formatBatchJson()`, so the ids are at the root in a batch too. CI installs only the newest version,
  so it does not catch a regression here.
- The id of an unsampled trace still joins the log lines of several services.
- logging-bundle has no other behaviour that the package would have to take over.

## Alternatives rejected

- **Formatter only, reading the active span at format time:** wrong ids, or none, behind a buffering handler.
- **Processor only:** the ids stay under `extra`, against the specification.
- **Depend on `keboola/api-error-control` and extend its formatter:** blocks Symfony 8.
- **Extend logging-bundle:** a service would need two packages for one concern.
- **Ids only for sampled spans:** logs of unsampled requests cannot be joined.

## Date

2026-11-30

# 0003. Replaces logging-bundle; log trace context by a processor and a formatter

## Context

Logs must carry the ids of the active trace. `keboola/logging-bundle` does one thing: it registers a Monolog
processor for Datadog ids, and only when the `ddtrace` extension is loaded. In an OpenTelemetry image it does
nothing.

## Decision

- This package replaces `keboola/logging-bundle` and owns the log integration.
- A Monolog processor writes `trace_id` and `span_id` (hex) into `extra` at log time.
- A formatter moves them to the root of the JSON line.
- The ids are written whenever the span context is valid (`isValid()`), unsampled spans included.
- logging-bundle gets a last release, marked as abandoned, after this package reaches 1.0.

## Why

- The OpenTelemetry specification
  [Trace Context in non-OTLP Log Formats](https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/compatibility/logging_trace_context.md)
  puts the ids at the top level of the record. A processor can write only under `extra`, so a formatter moves them.
- Handlers that buffer (`fingers_crossed`, `buffer`, `deduplication`) format records later, when another span or
  no span is active. A processor runs at log time. This follows from the design of Monolog; it was not tested.
- The id of an unsampled trace still joins the log lines of several services.
- logging-bundle has no other behaviour that the package would have to take over.

## Alternatives rejected

- **Formatter only, reading the active span at format time:** wrong ids, or none, behind a buffering handler.
- **Processor only:** the ids stay under `extra`, against the specification.
- **Extend logging-bundle:** a service would need two packages for one concern.
- **Ids only for sampled spans:** logs of unsampled requests cannot be joined.

## Date

2026-11-30

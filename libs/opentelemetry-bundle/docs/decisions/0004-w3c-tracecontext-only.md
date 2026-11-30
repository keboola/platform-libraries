# 0004. W3C `tracecontext` only, no baggage

## Context

The OpenTelemetry SDK defaults to the propagators `tracecontext,baggage`. Services call each other and also call
external hosts.

## Decision

The package makes `tracecontext` the default of `OTEL_PROPAGATORS`; the environment can override it
(record [0028](0028-package-owns-its-otel-defaults.md)). The package does not add a propagator of its own.

## Why

- With `tracecontext,baggage`, baggage in the context is sent to every target of an outgoing call, external hosts
  included. With `tracecontext`, no `baggage` header is sent even when baggage is set (tested with sdk 1.17.0).
- A code search found no use of baggage in Keboola PHP code.
- Callers that still use the Datadog tracer interoperate through the `traceparent` header. This follows from the
  default propagation styles of that tracer (`datadog,tracecontext`); it was not tested.

## Alternatives rejected

- **The SDK default `tracecontext,baggage`:** it can send free-form application data to third parties, with no
  consumer for it.
- **Vendor propagation formats (`x-datadog-*`, B3):** `traceparent` already connects the callers.

## Date

2026-11-30

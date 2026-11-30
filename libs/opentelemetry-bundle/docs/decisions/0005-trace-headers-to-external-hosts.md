# 0005. Trace headers to external hosts are accepted for now

## Context

Outgoing HTTP instrumentations inject `traceparent`, and `tracestate` when present, into every outgoing request.
They have no host check. This includes requests to third parties, such as webhooks.

## Decision

Accept it for now. The package has no host allowlist and no per-call switch.

## Why

- What leaves: random trace and span ids, the sampled flag, and, when a Datadog-traced caller was involved,
  sampling metadata in `tracestate`. With record [0004](0004-w3c-tracecontext-only.md), no baggage leaves.
- The Datadog tracer sent its own `x-datadog-*` headers in the same way, so exposure does not grow.
- In the other direction, an external caller of a public API can set `traceparent`, and the server span then joins
  that trace id. With the `always_on` sampler, the caller's sampled flag has no effect.
- Not checked: whether an egress proxy or NAT strips these headers.

## Alternatives rejected

For now; each stays possible later.

- **Strip the headers at an egress proxy:** needs infrastructure work outside this package.
- **Opt-out per call for known external targets:** every such caller must be found and changed.
- **A host allowlist in the package:** more configuration in every service, and a wrong list breaks internal
  traces without an error.

## Date

2026-11-30

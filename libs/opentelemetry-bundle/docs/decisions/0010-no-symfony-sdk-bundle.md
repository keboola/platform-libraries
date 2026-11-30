# 0010. `open-telemetry/symfony-sdk-bundle` is not used

## Context

An official Symfony bundle exists and could be the base of this package.

## Decision

Do not build on it and borrow none of its code. The package declares a Composer `conflict` with
`open-telemetry/symfony-sdk-bundle`. This package itself exposes the tracer provider and propagator of the SDK
autoload as services.

## Why

Evaluated 0.5.0 on PHP 8.4, Symfony 7.4, sdk 1.17.0 and auto-symfony 1.7.1.

- It builds a second tracer provider in the container. That provider ignores `OTEL_SERVICE_NAME` (tested) and the
  `OTEL_BSP_*` export settings (read in its code), and is not flushed at exit. With its default batch processor,
  **0 spans** were exported.
- Next to auto-symfony it gave two server spans per request, and traces split between two providers and two
  `service.name` values.
- Its propagator is a no-op unless the application defines one, so the incoming `traceparent` was dropped.
- It has no Messenger propagation, flush per unit of work, scope reset, redaction, log integration or list of
  untraced commands. Its HTTP listener puts the query string into `url.path`.
- Version 0.x since 2022. Its CI tests Symfony 4.4 to 6.x only.
- A reported configuration bug,
  [opentelemetry-php#1146](https://github.com/open-telemetry/opentelemetry-php/issues/1146) (the configured
  exporter URL is ignored), is closed, and still reproduced in 0.5.0.

## Alternatives rejected

- **Use it as the base:** it conflicts with the rule that the SDK autoload and `OTEL_*` build the only provider.
- **Use only its instrumentation bundle:** its console listener is weaker than our own, and its HTTP spans
  duplicate those of auto-symfony.

## Date

2026-11-30

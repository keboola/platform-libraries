# 0002. One package for every PHP run mode

## Context

PHP services run in four ways: a web server that runs a script for each request (Apache with mod_php, PHP-FPM, or
FrankenPHP in classic mode), RoadRunner, Symfony Messenger consumers, and cron or console commands. Several services
need OpenTelemetry in more than one of these modes.

## Decision

One Composer package serves all PHP services in every run mode. It adds an SDK layer, configured by `OTEL_*`
environment variables, and a Symfony bundle. The SDK autoload stays the only builder of the tracer provider.

FrankenPHP in classic mode is tested (record [0029](0029-web-server-processes.md)). Its worker mode is not supported
yet: it is a long running mode, which would need a reset and an export after each request, as RoadRunner has (record
[0018](0018-roadrunner-unit-per-request.md)).

## Why

- The contrib instrumentations and `OTEL_*` variables are not enough alone. Every trial migration needed extra
  code of its own, such as a bounded OTLP transport, a flush after each unit of work, a log formatter or a console
  tracer.
- Reviews of that code found risks that shared code fixes once: a RoadRunner worker keeps a context scope
  after an unsampled request
  ([opentelemetry-php#2158](https://github.com/open-telemetry/opentelemetry-php/issues/2158)), the per-request
  flush ties worker time to the health of the collector, and the Messenger producer and consumer end up in
  separate traces.
- One flush of the default SDK transport to a stalled collector, with `OTEL_EXPORTER_OTLP_TIMEOUT=1000`, blocked
  for about 4.6 s (4 attempts). A transport with a 200 ms timeout and no retries blocked for 208–227 ms
  (sdk 1.17.0).

## Alternatives rejected

- **Copy a documented snippet into each service:** every fix then has to be made once per service.
- **Contrib and environment variables only:** it leaves the risks above open.
- **One package per run mode:** the transport, redaction and log code is the same in all modes.

## Date

2026-11-27, FrankenPHP modes added 2026-12-01

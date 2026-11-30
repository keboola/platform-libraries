# 0013. Home, name and owner

## Context

A shared package needs one place, one name and one team that answers for it.

## Decision

- Home: `libs/opentelemetry-bundle` in
  [keboola/platform-libraries](https://github.com/keboola/platform-libraries).
- Package `keboola/opentelemetry-bundle`, namespace `Keboola\OpenTelemetryBundle`, configuration key
  `keboola_open_telemetry`.
- Owner: team AJDA.
- Versions are `0.x` while a pilot runs, and `1.0.0` when the pilot service runs it in production. After 1.0, a
  change of span names, attribute keys, dropped spans or redaction output is a major version.

## Why

The monorepo already tests each library, publishes it to a standalone repository, offers a `dev-<branch>` version
for every branch, and releases from a tag. The package sits next to the bundles it relates to.

## Alternatives rejected

- **A repository of its own:** its CI and release process would have to be built and kept again.
- **Part of logging-bundle:** tracing is much more than logging (record
  [0003](0003-replace-logging-bundle.md)).

## Date

2026-11-30

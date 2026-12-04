# 0024. The PHP extension `protobuf` is recommended, with a warning at build time

## Context

The package exports spans as OTLP protobuf. The library `google/protobuf` encodes them in PHP code unless the PHP
extension `protobuf` is loaded. The export runs in the process of the service, at the end of a unit of work.

## Decision

- The extension is a Composer suggestion, not a requirement.
- When the container is built without it, the bundle logs one warning through the logger of the OpenTelemetry API.
  Record [0037](0037-build-warning-about-protobuf-can-be-turned-off.md) adds a setting that turns off this warning.

## Why

- A local measurement: encoding one span took about 0.43 ms in PHP code and about 0.016 ms with the extension,
  roughly 28 times less. A request with many database spans pays that for each of them.
- Without the extension the export is slower but complete, so the package must not refuse to install.
- A build is where somebody can still change the image. A message at run time would repeat in every process.
- The warnings of the build do not depend on `OTEL_PHP_AUTOLOAD_ENABLED`. The container is built in the image, where
  the environment of the deployment is not set, so a condition on it would hide them every time.

Limits:

- The warning describes the PHP that builds the container. When another PHP runs the application, with other
  extensions, the warning can be wrong in both directions.
- It goes where the OpenTelemetry API logs: the PHP error log by default. `OTEL_PHP_LOG_DESTINATION` and
  `OTEL_LOG_LEVEL` change that. It does not fail the build.

Record [0038](0038-ci-job-without-protobuf.md) adds a CI job that runs the tests without the extension.

## Alternatives rejected

- **`ext-protobuf` in `require`:** every image would have to compile or install it before it can use the package.
- **No warning:** a missing extension shows only as CPU time.
- **`trigger_error()`:** in debug mode Symfony turns a warning into an exception, and the build would fail.

## Date

2026-11-30

# 0046. A test case that proves a service exports its spans

Record [0048](0048-export-test-bundle-check-log-check-bootstrap.md) changes two points: the command check now fails
without the bundle also with `KBC_OTEL_TRACE_CLI=on`, and the request check can load a bootstrap file.

## Context

A service can have the package installed and still export nothing, or only a part: the bundle is not registered, the
image has no `opentelemetry` extension, its code turns a part off, or its log formatter drops the trace ids. Services
wrote such tests by hand, each in its own way. The test case of record [0032](0032-seeded-canary-test-case.md) answers
another question, which secrets leave a service.

## Decision

The package ships `Keboola\OpenTelemetryBundle\Testing\TelemetryExportTestCase`, with two assertions. A service uses
one or both.

- `assertRequestIsExported()` sends a `GET` through the kernel of the service in a new PHP process. It fails when the
  bundle is not registered, the status is 400 or higher, no `SERVER` span arrives, that span does not continue the
  incoming `traceparent` or has no status code, or a line logged during the request does not have the trace id.
- `assertCommandIsExported()` runs `bin/console`, `about` by default, and fails when the span of the command does not
  arrive.

Both run in the `test` environment and set only what a deployment sets, so a setting of php.ini or `.env` that stops the
export fails the test. The request process loads `.env` with Symfony Dotenv and does not run `tests/bootstrap.php`.

## Why

- **The status code is required.** A kernel that does not terminate leaves the span open. The test process ends and
  exports it anyway, a RoadRunner worker does not.
- **The bundle is checked by name.** Without it, Composer still loads the SDK and the instrumentation of Symfony, so
  the `SERVER` span of a request arrives anyway.
- **No `tests/bootstrap.php`.** The bootstrap of a service can call other services or require variables that this test
  does not need. What it puts into the environment with `putenv()` is passed on, and wins over `.env` files.
- **The trace id is searched as text** in the lines of the standard and error output, so a JSON formatter and a text
  formatter pass the same check. A service that logs to a file in its tests turns the check off with `checkLogs: false`.

It was tested with a small application on Symfony 6.4, 7.4 and 8. It does not test the environment of a deployment,
what only `prod` configures, the web server or a RoadRunner worker. With `KBC_OTEL_TRACE_CLI=on` in php.ini, the command
check passes also without the bundle. A service whose `.env.test` turns the export off passes
`['OTEL_SDK_DISABLED' => 'false']` as `$environment`.

## Alternatives rejected

- **Methods on `SeededCanaryTestCase`:** a service would extend a class about secrets to ask whether the export works.
  Both classes use the same internal code.
- **Ready test methods that read the kernel and the path from abstract methods:** a service without a web interface, or
  without commands, would have to skip one.

## Date

2026-12-08

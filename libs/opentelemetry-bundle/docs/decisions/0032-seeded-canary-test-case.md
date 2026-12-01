# 0032. A test case with seeded canaries, shipped for services

## Context

Redaction (record [0027](0027-redaction-rules.md)) covers what the package knows. A service has secrets and code that
the package does not know, so it has to be able to prove in its own tests which secrets leave it in telemetry. Such a
test passes falsely when nothing was recorded or nothing arrived.

## Decision

The package ships `Keboola\OpenTelemetryBundle\Testing\SeededCanaryTestCase`, a PHPUnit test case under `autoload`,
with PHPUnit in `suggest`. A test of a service plants canaries, runs its code in a new PHP process, and asserts that
no canary arrived at an OTLP receiver of the test.

- `canary()` makes a secret of lower case letters and digits. `watchSecret()` watches for a secret of the service, as
  it is, URL encoded and JSON escaped, in any case of its letters.
- `runPhp()` runs `php` with the environment of the test **without its `OTEL_*` variables**, and with
  `telemetryEnvironment()`, which turns the SDK on, sends traces, and metrics and logs when the process turns them on,
  to the receiver, records every span and waits 10 s for an export.
- `assertNoCanaryExported()` searches the bytes of every request that arrived. It **fails when no span arrived**, when
  no canary was planted, and when a collected log has `OpenTelemetry: [error]`, such as that of a failed export.
- A test asserts the exit code of its process and the names of the spans that it expects, always both: a process that
  is killed after a first export logs no error.
- A known leak is listed by the label of its canary, with a reason, and **must still happen**.
- `assertNoCanaryInLogs()` is apart: it searches the output of the processes and what `collectLog()` got.
- A failure names the label of a canary, never its value.

The library itself runs its canaries through every run mode with this class, with HTTP calls and a MySQL database
(`tests/Integration/Canary`, `tests/Web/CanaryTest.php`).

## Why

- **A new process.** The SDK is set up while Composer loads the packages, so the process of PHPUnit cannot switch its
  telemetry to a receiver afterwards. A new process also has the setup that a deployment has.
- **`autoload`, not `autoload-dev`.** Composer reads `autoload-dev` of the root package only. The classes are loaded
  only when a test uses them, so a service without PHPUnit in production is not affected.
- **The failure on no span.** A process whose export fails, or a server that still holds its spans, would otherwise
  pass.
- **`COMPOSER_DEV_MODE`.** Composer sets it for its scripts, and the SDK does not start in a process that has it
  ([opentelemetry-php#1673](https://github.com/open-telemetry/opentelemetry-php/issues/1673)). The tests of this
  library, run as `composer tests`, received no span until `telemetryEnvironment()` set it to `0`.
- **Known leaks that must happen.** A list of allowed names would stay after a limit is gone, and would hide a test
  that no longer plants the canary.
- **No inherited `OTEL_*` variables.** With `OTEL_ATTRIBUTE_VALUE_LENGTH_LIMIT=4` or
  `OTEL_PHP_DISABLED_INSTRUMENTATIONS=all` in the environment of PHPUnit, as `phpunit.xml`, CI or a development
  container can set them, a test with a leak passed.
- **Logs apart.** The package does not redact logs, and what a framework logs about an exception holds its message.

Tested with PHPUnit 10.5, 11.5 and 12.5, PHP 8.2 and 8.4, sdk 1.17.0 and 1.18.0. Before PHPUnit 10, the attribute
that stops the receiver after each test does nothing.

Limits:

- The search does not find a secret that is encoded another way, such as base64, hashed or cut short.
- A canary that the code never receives is absent too. Check that the spans that should hold it were recorded
  (`exportedTraces()`, `exportedSpanNames()`).
- A server that the test starts itself needs `telemetryEnvironment()`, must not inherit other `OTEL_*` settings, and
  has to have exported before the assertion.
- A known leak is allowed in every place, so it can hide the same canary in a new place.
- A process that ends before its last export without an error in its log, such as by `SIGKILL`, passes when an
  earlier export arrived.
- It needs no network, and listens on `127.0.0.1` only: the code under test has to run on the same host.

What the canary run of the library does not prove, so these are no coverage. Unit tests cover the rules:

- User info in the URL of a received request: Symfony leaves it out of the URL.
- `with params` and `, query was:` in errors: Doctrine DBAL 3.9 and 4 write neither.
- `db.query.parameter.*`: auto-pdo records no parameter.
- `process.command_args`: sdk 1.17 and 1.18 record no argument, so the canary of an argument is absent anyway.
- The headers of a received request and the header of a Messenger message: no instrumentation of the supported set
  records them, so their canaries are absent anyway.

## Alternatives rejected

- **A trait:** the setup holds state and a receiver per test. A test that needs another base class runs its canaries
  in a test of its own.
- **An exporter in memory, in the process of PHPUnit:** it would test another setup than the one of a deployment, and
  needs the SDK to be set up before Composer loads it.
- **An OpenTelemetry Collector:** every test run would need another container.

## Date

2026-12-01

# 0033. Fallback prefix when the app name is not known

## Context

`Attr::app()` prefixes a custom attribute with `app_name`. `KeboolaOpenTelemetryBundle` sets the name in its `boot()`
([record 0006](0006-span-ownership-and-naming.md)). Code that runs before that has no name to use: `boot()` of a
bundle that is listed earlier, a script without the bundle, or a unit test of a class that sets attributes.
`Attr::app()` threw a `LogicException`.

## Decision

Without a known app name, `Attr::app($name)` returns `unknown_app.$name`. It does not throw, log or raise a PHP
warning. `Attr::setAppName()` stays `@internal`, and the boot of the bundle still sets the real name.

## Why

- Tracing must not break application code. A missing boot should lose a prefix, not stop a request.
- Unit tests need no call to an `@internal` method. A PHP warning would fail the tests that run with
  `failOnWarning`.
- `unknown_app` follows the precedent of the service semantic convention, which tells SDKs to use `unknown_service`
  when no service name is set
  ([service attributes](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/resource/service.md)).
- `unknown_app` is a valid `app_name`: it matches `^[a-z][a-z0-9_.-]*$` and is not a semantic-convention
  namespace. A test checks it against the same configuration rules as a real name.
- The prefix is easy to find in a backend, so an attribute that was written before the boot can be traced.

## Alternatives rejected

- **Throwing `LogicException`:** the behaviour of 0.1.0. It breaks code for the sake of tracing.
- **No prefix:** the attribute could then clash with a semantic-convention name.
- **A PHP warning:** it fails tests that run with `failOnWarning`.
- **A log line:** the OpenTelemetry logger writes to `error_log()` and fails no test, but it would print in every unit
  test of a service that builds classes without a kernel, and once per call in a script without the bundle. The
  prefix itself is visible in the backend.
- **A public `Attr::setAppName()`:** it adds public API and a setup step in every test, which this change removes.

## Date

2026-12-03

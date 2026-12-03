# 0033. Fallback prefix when the app name is not known

## Context

`Attr::app()` prefixes a custom attribute with `app_name`. The bundle sets the name when the kernel boots
([record 0006](0006-span-ownership-and-naming.md)). Code that runs before that, or without a kernel, such as a unit
test of a class that sets attributes, had no name to use. `Attr::app()` threw a `LogicException`.

## Decision

Without a known app name, `Attr::app($name)` returns `unknown_app.$name`. It does not throw, log or raise a PHP
warning. `Attr::setAppName()` stays `@internal`, and the kernel boot still sets the real name.

## Why

- Tracing must not break application code. A missing boot should lose a prefix, not stop a request.
- Unit tests need no call to an `@internal` method. A PHP warning would fail the tests that run with
  `failOnWarning`.
- `unknown_app` is a valid `app_name`: it matches `^[a-z][a-z0-9_.-]*$` and is not a semantic-convention
  namespace. A test checks it against the same configuration rules as a real name.
- The prefix is easy to find in a backend, so an attribute that was written before the boot can be traced.

## Alternatives rejected

- **Throwing `LogicException`:** the behaviour of 0.1.0. It breaks code for the sake of tracing.
- **No prefix:** the attribute could then clash with a semantic-convention name.
- **A warning or a log line:** it fails tests with `failOnWarning`, and the bundle has no logger at that point.

## Date

2026-12-03

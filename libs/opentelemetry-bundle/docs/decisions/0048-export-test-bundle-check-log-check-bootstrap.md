# 0048. The export test: the bundle, the logger and a bootstrap file

## Context

In the test of record [0046](0046-export-test-case.md), the command check passed without the bundle when
`KBC_OTEL_TRACE_CLI` was on, the log check needed `framework.test`, and a kernel that needs a bootstrap could not
use the request check.

## Decision

- The bundle says that it booted: it writes to the file that the command check names in `KBC_OTEL_EXPORT_CHECK_FILE`,
  only in the environment `test`.
- In `test`, the bundle makes `logger` public as `keboola_open_telemetry.export_test_logger`.
- `assertRequestIsExported()` takes a `bootstrap:` file.

## Why

The exported span is the same with and without the bundle. The logger is private, so without `framework.test` code in
`src/Testing` alone cannot reach it.

## Alternatives rejected

- **`bin/console debug:container`:** a second process, slow with debug off, whose output can hold secrets.
- **A mark on the span:** telemetry for the sake of a test, and a command without a span could not tell.
- **A kernel subclass in the test:** a kernel can be `final`.

## Date

2026-12-08

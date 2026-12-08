# 0048. The export test: how it finds the bundle and the logger, and a bootstrap file

## Context

The test case of record [0046](0046-export-test-case.md) had three gaps. `assertCommandIsExported()` passed without
the bundle when php.ini or `.env` set `KBC_OTEL_TRACE_CLI=on`. The log check needed `framework.test`. An application
whose kernel needs something that its front controller does first could not use the request check.

## Decision

- The command check gives the command process an empty file in `KBC_OTEL_EXPORT_CHECK_FILE`. The bundle writes to it
  when it boots in the environment `test`, and the check fails when the file stays empty. It is not a setting: nothing
  else reads or sets it.
- In the environment named `test`, and only there, the bundle makes the `logger` service public under
  `keboola_open_telemetry.export_test_logger`. The log check writes to it. A kernel that runs under another
  environment name fails the log check, which says why.
- `assertRequestIsExported()` takes `bootstrap:`, a PHP file that is loaded after `.env` and before the kernel is
  created, in a scope of its own.

## Why

- **The exported span cannot tell.** With the switch on, the span that the package starts at `Application::run()`
  (record [0044](0044-console-root-span-starts-at-application-run.md)) has the same name and kind with and without
  the bundle.
- **`boot()` runs in every command**, with a warm cache and with debug off, and only for a registered bundle. It
  needs no second process and reads no output, which can hold secrets.
- **A path from the environment is written to** only in `test`, and only when the file exists.
- **The logger is private** and MonologBundle keeps it so. Without `framework.test`, nothing outside the container
  can reach it, so code in `src/Testing` alone cannot do it.

Tested with Symfony 6.4, 7.4 and 8.

## Alternatives rejected

- **Set `KBC_OTEL_TRACE_CLI` for the command so that php.ini and `.env` cannot decide:** it needs a value that the
  package does not know, and the failure could not say that the bundle is missing.
- **Run `bin/console` through a script of the package, or with `auto_prepend_file`:** Symfony Runtime needs the real
  script, and the option replaces the prepend file of an application.
- **A mark on the command span:** an attribute in telemetry for the sake of a test, and a command without a span could
  not tell.
- **`bin/console debug:container` after the command:** a second process, more than a second in a large application
  with debug off, because Symfony compiles the container again. Its output needs parsing, because an application can
  log around it, and can hold secrets.
- **A kernel subclass of the test that adds the compiler pass:** a kernel can be `final`, and the subclass changes
  the names of its cached container.
- **Require `framework.test` and only say so:** an application would change its test configuration for this test.

## Date

2026-12-08

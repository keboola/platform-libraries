# 0048. The export test: how it finds the bundle and the logger, and a bootstrap file

## Context

The test case of record [0046](0046-export-test-case.md) had three gaps. `assertCommandIsExported()` passed without
the bundle when php.ini or `.env` set `KBC_OTEL_TRACE_CLI=on`. The log check needed `framework.test`. An application
whose kernel needs something that its front controller does first could not use the request check.

## Decision

- After the command, the command check runs `bin/console debug:container --parameters --format=json` and requires the
  parameter `keboola_open_telemetry.app_name`. When that command fails, the test says that it cannot check, not that
  the bundle is missing.
- In the environment named `test`, and only there, the bundle makes the `logger` service public under
  `keboola_open_telemetry.export_test_logger`. The log check writes to it. A kernel that runs under another
  environment name fails the log check, which says why.
- `assertRequestIsExported()` takes `bootstrap:`, a PHP file that is loaded after `.env` and before the kernel is
  created, in a scope of its own.

## Why

- **The exported span cannot tell.** With the switch on, the span that the package starts at `Application::run()`
  (record [0044](0044-console-root-span-starts-at-application-run.md)) has the same name and kind with and without
  the bundle.
- **The parameter list, not one parameter:** `--parameter=` exits with 1 both for a missing parameter and for a
  command that cannot run.
- **The names are searched as text**, because an application can print lines of its own around the JSON.
- **The extra process** took about 0.1 s in a small application, with a cached container, with debug on and off.
  Symfony compiles the container again for `debug:container` while debug is off, so a large application pays more
  there. A large application was not measured.
- **The logger is private** and MonologBundle keeps it so. Without `framework.test`, nothing outside the container
  can reach it, so code in `src/Testing` alone cannot do it.

Tested with Symfony 6.4, 7.4 and 8.

## Alternatives rejected

- **Set `KBC_OTEL_TRACE_CLI` for the command so that php.ini and `.env` cannot decide:** it needs a value that the
  package does not know, and the failure could not say that the bundle is missing.
- **Run `bin/console` through a script of the package, or with `auto_prepend_file`:** Symfony Runtime needs the real
  script, and the option replaces the prepend file of an application.
- **A mark on the command span:** an attribute in production telemetry for the sake of a test.
- **A kernel subclass of the test that adds the compiler pass:** a kernel can be `final`, and the subclass changes
  the names of its cached container.
- **Require `framework.test` and only say so:** an application would change its test configuration for this test.

## Date

2026-12-08

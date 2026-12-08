# 0016. A process that ends abnormally leaves ERROR spans

> Record [0045](0045-signal-that-a-command-survives.md) narrows "a command stopped by a signal": a command that handles
> the signal and goes on is not stopped by it.

## Context

A PHP process can end while spans are open: through `exit`, a fatal error or a signal. Nothing ends such a span,
so it is not exported, or it is exported without a status and the failed work looks successful.

## Decision

- At shutdown, the package ends every span that is still in scope, before the SDK exports.
- When it does so, and the signals of plain scripts: record [0030](0030-command-line-process-span-and-signals.md).
- After a fatal PHP error it first sets the status to ERROR, with the description `PHP fatal error <type>`, such as
  `PHP fatal error E_ERROR`.
- A command stopped by a signal gets ERROR with the description `terminated by signal <number>`. The console tracer
  sets it (record [0017](0017-console-root-spans.md)) on its root span, or on the span of the process that the command
  runs under, and the spans still open at shutdown get it too. A fatal error takes precedence over a signal for those.
  A signal is the normal end of a command that gets no root because of `console.untraced_commands`, `KBC_OTEL_TRACE_CLI` or `RR_MODE`, and sets
  nothing.
- No new attribute is added.

## Why

Local tests with sdk 1.17.0, auto-symfony 1.7.0, a RoadRunner worker, a Messenger consumer and a console command,
without such a step:

- After a fatal error, the root span of a console command was not exported. The span of a consumed message was
  exported with an unset status, or not at all. Under RoadRunner the root span was ERROR.
- A traced command stopped by SIGTERM ended with `process.exit.code` 0 and an unset status. Symfony Console catches
  the signal and exits normally.
- The shutdown function of the SDK did export after fatal errors. It cannot run after SIGKILL.

The semantic conventions define `process.exit.code` but no attribute for the signal that ended a process
([process registry](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/registry/attributes/process.md)).

The shutdown step of the package is tested on PHP 8.2 and 8.4 in command line processes, with an uncaught
exception and with an exhausted memory limit. An independent run on PHP 8.4 got the same ERROR spans also after an
undefined function, after an execution time limit (`set_time_limit(1)`) and after a fatal error in a web request
(built-in web server). Not tested: a RoadRunner worker, a Messenger consumer.

Limits:

- Only spans in scope are ended. A span that was started and never activated is lost.
- A shutdown function of the application that throws, calls `exit()` or ends in a fatal error stops the export:
  nothing is exported.
- The message of the error is left out, because it can hold secrets. A description that a span already had is
  replaced.
- The type comes from `error_get_last()`. A shutdown function registered before the package that raises a warning
  hides the fatal error.
- The data of a process that gets SIGKILL is lost.
- While assertions are on, as in development and in debug mode, a scope that the application made current with
  `activate()` and still holds at the end of the process is reported as `missing call to Scope::detach()`, also after
  the package has ended its span.

## Alternatives rejected

- **An own attribute for the signal or the error:** the status already says that the work failed.
- **The error message as the description:** free text from a crash is the text most likely to hold values.
- **Ending the spans without a status:** a crashed command would look successful.

## Date

2026-11-30

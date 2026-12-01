# 0017. A root span for every console command, with a few exceptions

## Context

`opentelemetry-auto-symfony` creates no span for a console command (1.7.1). Without one, every database query and
HTTP call of a cron job is a trace of its own. A root span over the wrong command does harm too: one span over a
consumer puts every message into one trace, and commands of an image build or a deployment only add noise. Some
processes have a root span already, started before the application runs.

## Decision

The bundle starts a `SERVER` span for every console command, named by the name of the command (never by an alias or
by the raw input), in the instrumentation scope `keboola.opentelemetry_bundle.console`. It starts none:

1. for a long-running command: `messenger:consume`, the names and patterns (such as `app:worker:*`) of
   `console.untraced_commands`, and every command while `RR_MODE` is set (added by record
   [0018](0018-roadrunner-unit-per-request.md));
2. for `cache:*` and `assets:*`;
3. while a valid span is current, so there is never a second root. This covers a command that another command runs.

The span gets `process.exit.code` and the exception of the command. Its status is ERROR when the exit code is not 0,
with the message of the exception, or `Exit code <code>` without one. A signal changes the status as described in
record [0016](0016-status-on-abnormal-end.md): SIGINT, SIGQUIT and SIGTERM, also when the command then finishes, and
any signal that ends the command. After such a signal, the spans that are still open when the process ends get the
same status, whoever started them.

**Under a root span of the process** (rule 3), the outermost command puts `process.exit.code` and the same status on
the local root span, and records no exception event there. A local root span of a contrib instrumentation gets no
exit code and no status from the command; only a signal marks it, as above. It is never renamed
(record [0006](0006-span-ownership-and-naming.md)).

**For a long-running command** a signal is the normal way to stop. It changes no status, and the exit code of a
command that a signal ended counts as success. Any other exit code but 0 still fails the span of the process. This
holds for the commands that it runs too: after their signal, only a root of their own gets the status, and the other
open spans get none.

The tracer makes its contexts current with `Context::storage()->attach()`, as contrib does, and ends its span also
when detaching fails. The tracer flushes nothing: the SDK exports when the process ends. `console.enabled: false` turns the tracer off. It
is registered only when `symfony/console` is installed.

## Why

- Tracing every command, and listing the exceptions, needs no setup for most services and misses no new cron job.
- A test runs a real command in its own process and receives its spans at an OTLP endpoint: the root and its child
  arrive without any flush by the tracer, also when a signal ends the process.
- Symfony Console handles SIGINT, SIGTERM, SIGUSR1 and SIGUSR2 (and more in later versions) when `pcntl` is loaded,
  and then ends the command itself. Symfony 6.4 and 7.4 exit with 0 by default, so a command stopped by SIGTERM
  looked successful. Symfony 8 exits with 128 plus the number of the signal.
- The scopes of `Context::activate()` report every other order of detaching while assertions are on, as in the debug
  mode of Symfony, and a signal or `exit` during a command causes such an order. With them, a command stopped by a
  signal while it had an open span lost its root in debug mode, and on Symfony 6.4 `exit(4)` in debug mode became
  exit code 255.
- Tested with Symfony 6.4.3, 6.4.51 and 7.4.24 on PHP 8.2 and 8.4 (6.4.3 as part of a run with the lowest
  dependencies), and with Symfony 8.2.0 on PHP 8.4.

Limits:

- Without `pcntl`, Symfony Console handles no signal, and the process dies without an export.
- A command that is not found gets no span.
- A scope that the application activates and never detaches stays current after `$application->run()` returns, so
  the next command in the same process starts no root and joins that trace.
- The environment variable `TRACEPARENT` is not read. Without a span of the process that continues it, the command
  starts a new trace.
- A listener of `console.command` with a priority above 1024 runs before the span starts. When it throws, the
  command has no span.
- A command that ends the process with `exit` has its span ended at shutdown, without an exit code.
- When a signal ends the process inside a command that another command runs, the end of the outer command may not be
  seen: its span has the status, but can lack the exit code.
- A long-running command that is not listed has one span over its whole life.
- A command that the code of a service runs inside its own span puts its exit code on the local root span of that
  work, even in a process that goes on.

## Alternatives rejected

- **A list of traced commands, such as `app:*`:** each service would have to configure it, and a new command is
  silently untraced.
- **The transaction span of the SDK:** it is named after the script, does not record the error of the command, and
  its exporter does not redact (record [0028](0028-package-owns-its-otel-defaults.md)).
- **A second root under the span of the process:** two spans for one process, and the outer one without a result.
- **A flush when the command ends:** the process ends right after, and the SDK exports then.

## Date

2026-11-30

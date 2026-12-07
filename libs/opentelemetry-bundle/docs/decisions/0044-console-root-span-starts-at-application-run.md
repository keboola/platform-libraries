# 0044. The console root span starts at Application::run()

## Context

The root span of a console command (record [0017](0017-console-root-spans.md)) starts at the `console.command` event,
which Symfony Console dispatches inside `Application::doRun()`. A service often overrides `doRun()` and works around
`parent::doRun()`: it takes a run lock before and releases it after, with queries and calls. That work happens before
the event and after the command, so each query is a root span, a trace of its own, and the log lines of the lock have
no trace id. In a test drive, one cron run of a service had 11 such loose roots next to its one command trace.

The work cannot be moved into the command: the service owns `doRun()`.

## Decision

- The package hooks `Symfony\Component\Console\Application::run()` with ext-opentelemetry. The pre hook starts a
  `SERVER` span named `console` in the scope `keboola.opentelemetry_bundle.console` and makes it the current span. It
  starts none:
  - outside the command line (`PHP_SAPI` is not `cli`);
  - while the environment has `RR_MODE` (record [0018](0018-roadrunner-unit-per-request.md));
  - while a valid span is current. So a command that runs another command with `run()` has one span, and so has a
    process under the span of `ProcessSpan` (record [0030](0030-command-line-process-span-and-signals.md)).
- At the `console.command` event the console tracer **takes over this span** as the root of the outermost command: it
  renames the span to the name of the command, and the rules of record 0017 apply to it as before: exit code, status,
  exception, signals. The span ends at the end of `run()`, so it covers what the application does after
  `parent::doRun()`. `run()` that ends the process (auto exit, or `exit()` in a command) ends it too: the post hook
  also runs then.
- **An untraced command** (the list `console.untraced_commands`, `#[UntracedCommand]`, `KBC_OTEL_TRACE_CLI=off`): at
  the event the tracer records the trace id of the span in `DroppedTraces`, and the `otlp` exporter drops every span
  of that trace. The units of work of the command start after the event, as roots of traces of their own: the tracer
  puts a context without a span on top, as it does for the span of contrib in record
  [0025](0025-contrib-console-instrumentation.md). Without it, a failed call of the command would be a child of the dropped span
  and vanish, and a successful one would lose its parent. A span that the application starts after the command, such as the
  release of a lock, still belongs to the dropped trace.
- The window of record 0043 (`UntracedCommands`) is opened and closed only by the console tracer, once for each
  untraced command, as before. The hook does not count a run. The calls before the event need no window: they belong
  to the dropped trace.
- **A run with no `console.command` event**, for example `--version` or an unknown command, is dropped unless it ends
  with an error. Its span keeps the name `console`. An error is an exception that `run()` throws, an exit code that is
  not 0 returned by `run()`, or an exception that the application renders (the package hooks `renderThrowable()` for
  that). `list` and `help` are ordinary commands: they have the event, and get a root span like any other command that is
  not in the list.
- The list `console.untraced_commands` keeps its default. The filter is in the `otlp` exporter only, as in records 0040
  and 0043.

## Why

- A hook on `run()` starts before the application's own `doRun()` and ends after it, whatever the service puts in
  between. The event cannot know the work around it.
- The name of the command is known only at the event, so the span has a provisional name and the tracer renames it.
  An untraced command is known only then too: the span is dropped with its trace, instead of leaving the work before
  the event as loose roots.
- Tested in a process with an application that overrides `doRun()` and does query-like work before and after
  `parent::doRun()`: those spans are children of the command span, with and without auto exit; with a command that
  fails, a signal, a nested `run()`, `RR_MODE`, the stand-in of the contrib instrumentation (record 0025), an untraced
  command, `--version`, an unknown command and an error before the command. The post hook was seen to run after
  `exit()` with ext-opentelemetry 1.5.0 on PHP 8.2 and 8.4.

What changes for a service:

- The root of a traced command starts earlier and ends later, so its duration is that of the whole run.
- With the contrib instrumentation of record 0025, the root is the span of this package, and the `INTERNAL` span of
  contrib is its child. The span of contrib of an untraced command is dropped with the trace; before, it was exported
  as a root over the life of a daemon.

What is lost or not covered:

- **The boot of the kernel in a front script before `run()`** (for example a `cli.php` that builds the kernel and then
  calls `run()`) is not covered. A start when the SDK loads would cover it, and would also trace every PHP command
  line process, `composer` included. It is built only if a later test drive shows that the boot is needed.
- In an untraced command, a failed query or call before the event or after the command is dropped with its trace.
  Record 0043 keeps failures; here the span of the run has no error status to keep them with.
- A span of the dropped trace that was already exported before the decision stays exported: the exporter sends a batch
  when it is full, or when the process flushes it. The decision comes at the first command event, usually
  milliseconds after the start.
- A run that ends with `exit()` inside `run()` without a rendered exception gives the package no exit code. A service
  that returns a non-zero code from its own `doRun()` without an exception and with auto exit is dropped when it has
  no command.
- **An application without the console tracer** (a plain `Application` with no event dispatcher of the bundle, a
  `SingleCommandApplication`, a tool from `vendor/bin`) never takes over the span. Everything in the run is a child of
  `console`. A run that ends with exit code 0 is dropped with its trace, `INTERNAL` unit spans included, and a run that
  fails is exported as one trace named `console`. Tested. A hook on `Command::run()` could release a span that nobody
  took over; it is not built, because the hook runs only where the SDK is on and the application has no tracer.
- The span of an untraced daemon stays open for the life of the process. It holds no data of the daemon, and it ends
  at shutdown with the other spans in scope (record [0016](0016-status-on-abnormal-end.md)); the trace is dropped, so a
  signal changes nothing that is exported (tested with `SIGTERM`).
- The span of the run is made with the global tracer provider before the first command, so the SDK builds its
  providers at the start of `run()`.

## Alternatives rejected

- **Hooking `doRun()` as the contrib proposal does:** it ends the span by taking whatever scope is on the top of the
  stack (record 0025), and `run()` also covers the setup of the input and the output.
- **Making the work around the command traced by the service:** each service would repeat it, and the lock work would
  still need a root.
- **Starting the span when the SDK loads:** see above; kept for later.
- **Adding `list` and `help` to the default list:** they are traced in released versions, so this change alters
  nothing for them.

## Date

2026-12-07

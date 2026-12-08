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
  - while the switch `KBC_OTEL_TRACE_CLI` is off;
  - while a valid span is current. So a traced command that runs another command with `run()` has one span, and so
    has a process under the span of `ProcessSpan` (record [0030](0030-command-line-process-span-and-signals.md)).
- At the `console.command` event the console tracer **takes over this span** as the root of the first command of the run: it
  renames the span to the name of the command, and the rules of record 0017 apply to it as before: exit code, status,
  exception, signals. The span ends at the end of `run()`, so it covers what the application does after
  `parent::doRun()`, and `run()` that ends the process (auto exit, or `exit()` in a command) ends it too: the post hook
  also runs then. What the application does after the command fails the root as well:
  - an exception that the application renders after the command, such as a failed release of a lock;
  - a code that `run()` returns and is not 0 (`Exit code N`);
  - with auto exit, after a rendered exception, the root gets the code that Symfony then uses: the code of the
    exception when it is a number above 0 (at most 255), else 1.

  A command that prints an error that it handled itself, with `renderThrowable()`, does not fail the root: the package
  counts a render only while the `run()` of the command is not under way. A listener that throws after that `run()`,
  such as one of the error event or one of the end of the command above the tracer, is counted, and so is the
  error of a run whose command a listener disabled: `doRunCommand()` ends that run too. A command that runs itself
  with `run()` and then renders an error that it handled fails the root: the inner `run()` ends the outer one.
  Each exception is recorded once on the root, the one
  of the command and, when a listener replaces it, the replacement.
- **An untraced command** (the list `console.untraced_commands` or `#[UntracedCommand]`): at
  the event the tracer records the trace id of the span in `DroppedTraces`, and the `otlp` exporter drops every span
  of that trace. The units of work of the command start after the event, as roots of traces of their own: the tracer
  puts a context without a span on top, as it does for the span of contrib in record
  [0025](0025-contrib-console-instrumentation.md). That context is built on the one from before the span of `run()`:
  the SDK keeps the suppression of a second `SERVER` span in the context of a `SERVER` span, and a span that is
  replaced by an invalid one would still hide every `SERVER` unit of the command. So a value that the application
  attaches to the context between the start of `run()` and the command (in its own `doRun()`) is not seen by an
  untraced command or by a bare one. Without the context, the work of the command would be a child of the dropped
  span and vanish. A span that the application starts after the command, such as the release of a lock, still belongs
  to the dropped trace.
- **The registry of dropped traces** keeps the last 4096 trace ids, with every exporter, and forgets none when its
  spans are exported. A cap is simpler than forgetting at the export, which only the `otlp` factory could do, and it
  keeps a trace that a late span still belongs to: a span that is still open when `run()` ends, and ends after a
  flush, is dropped too. The limit is more than the 2048 spans that the batch processor holds by default, so no trace
  is forgotten while a span of it waits for the export; that assumes `OTEL_BSP_MAX_QUEUE_SIZE` and
  `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` are at most 4096. A span of a trace that is 4096 drops old is not dropped. A run
  that was dropped adds its trace again when it ends, so that the runs that it made in the meantime, such as a daemon
  that runs untraced commands with `run()`, do not push it out before its last spans.
- **Log records** get no `trace_id` and `span_id` of a trace that is in the registry, with every exporter. A run
  whose span is not sampled is not added to it, so its records keep the ids, as in any unsampled span.
- **A command that runs another command with `run()`:** each `run()` that starts under no valid span has a span of its
  own, and the tracer takes the span of the run that no command has taken, whatever the commands before it did. So a
  traced command that an untraced one runs gets its own root, and a listener that throws at the end of a command does
  not drop the next one.
- **A bare console application** is one where nothing takes over the span: a plain `Application` without the bundle's
  event subscriber, a `SingleCommandApplication`, a script that uses a vendor tool. The package finds it with two
  hooks: one on `Application::doRunCommand()` names the command that the application is about to run, and one on
  `Command::run()` acts on that command, when the span is not taken yet. The tracer takes the span at the command
  event, which comes inside `doRunCommand()`, so with the tracer the span is taken before the command runs. **Only the
  command that the `doRunCommand()` of the run gets decides the bare path.** The hook marks the command of the
  innermost `run()` that has a span of its own, and the bare path acts on that command and no other. A command that
  anything else runs is part of the run of the command that follows, whatever the application is: one that the
  application runs in its own `doRun()` with `run()` or `find()->run()`, one that an override of `doRunCommand()` or
  a listener of the command event above the tracer runs before the command, and one that another application runs
  with its `run()`. So the helper is a child of the root of the real command, and it is dropped with an untraced real
  command, for a plain application, a kernel application and a helper that the application made and did not add to
  itself. By design, a helper that the application runs with `doRunCommand()` itself is the command of the run: its
  command passes through the hook, as the one that was asked for does. A kernel application that does so loses the
  real command, which is contrived. **A bare application is untraced unless `KBC_OTEL_TRACE_CLI` is `on`.** Untraced,
  the hook drops the trace and runs the command in a context without a span, as the tracer does for an untraced
  kernel command. With the switch on, the hook names the span after the command (`console command` without a name)
  and puts the exit code, the exception and the status on it, as the tracer does for a kernel command; the span stays
  a normal root, on success and on failure. A `SingleCommandApplication` gets `console command` too: Symfony names it
  after the path of the script.
- **The switch `off`** makes the hook of `run()` do nothing, and the hooks of the command find no span. The loose
  client spans that remain, such as a lock around `doRun()`, are not started by record
  [0043](0043-root-client-spans-not-exported.md).
- **A run with no `console.command` event**, for example `--version` or an unknown command, is dropped unless it ends
  with an error. Its span keeps the name `console`. Without a command nothing tells a bare application from a
  kernel one, so the rule is the same for both. An error is an exception that `run()` throws, an exit code that is
  not 0 returned by `run()`, or an exception that the application renders (the package hooks `renderThrowable()` for
  that). `list` and `help` are ordinary commands: they have the event, and get a root span like any other command that is
  not in the list.
- The list `console.untraced_commands` keeps its default. The filter is in the `otlp` exporter only, as in records 0040
  and 0043.

The state of one `run()` (`ProvisionalSpan`). Each arrow names who changes which field:

```mermaid
stateDiagram-v2
    state "no command yet" as Open
    state "root of a kernel command" as Root
    state "untraced kernel command, dropped" as Untraced
    state "bare command, switch on" as Bare
    state "bare command, dropped" as BareDropped
    state "isFinished" as Finished

    [*] --> Open: run() pre
    Open --> Open: doRunCommand() pre sets nextCommand
    Open --> Root: tracer, console.command<br/>sets isClaimed, runningCommand, isCommandRunning
    Open --> Untraced: tracer, console.command<br/>sets isClaimed, isDropped, quietScope
    Open --> Bare: Command run() pre of nextCommand<br/>sets isClaimed, bareCommand
    Open --> BareDropped: Command run() pre of nextCommand<br/>sets isClaimed, bareCommand, isDropped, quietScope
    Root --> Root: tracer, console.error sets recorded<br/>Command run() or doRunCommand() post clears isCommandRunning
    Untraced --> Untraced: tracer, console.terminate clears quietScope
    Bare --> Bare: Command run() post clears bareCommand, sets recorded
    BareDropped --> BareDropped: Command run() post clears bareCommand, quietScope
    Open --> Finished: run() post<br/>sets isDropped when there was no error
    Root --> Finished: run() post
    Untraced --> Finished: run() post clears quietScope
    Bare --> Finished: run() post
    BareDropped --> Finished: run() post clears quietScope
    Finished --> [*]
```

`renderThrowable()` sets `hasError` in the innermost `run()`, unless its command is running (`isCommandRunning`, or
`bareCommand` is set) or the error is the `recorded` one.

## Why

- A hook on `run()` starts before the application's own `doRun()` and ends after it, whatever the service puts in
  between. The event cannot know the work around it.
- The name of the command is known only at the event, so the span has a provisional name and the tracer renames it.
  An untraced command is known only then too: the span is dropped with its trace, instead of leaving the work before
  the event as loose roots.
- Tested in a process with an application that overrides `doRun()` and does query-like work before and after
  `parent::doRun()`: those spans are children of the command span, with and without auto exit; with a command that
  fails, a signal, a nested `run()`, `RR_MODE`, the stand-in of the contrib instrumentation (record 0025), an untraced
  command, `--version`, an unknown command and an error before the command. A bare application runs as a plain
  `Application` and as a `SingleCommandApplication`, with the switch unset, on and off, with exit code 0, a non-zero
  exit code and an exception, and a command that runs another one with `find()->run()`. A helper that the application runs
  before the real command is tested for a plain, a bare and a kernel application, with the helper added and not added
  to the application, with a traced and an untraced real command. The post hook was seen to run after `exit()` with
  ext-opentelemetry 1.5.0 on PHP 8.2 and 8.4.

What changes for a service:

- The root of a traced command starts earlier and ends later, so its duration is that of the whole run.
- With the contrib instrumentation of record 0025, the root is the span of this package, and the `INTERNAL` span of
  contrib is its child. The span of contrib of an untraced command is dropped with the trace, unless the switch is off or the
  process is a RoadRunner worker, where no span of `run()` starts; before, it was exported as a root over the life of
  a daemon.

What is lost or not covered:

- **The boot of the kernel in a front script before `run()`** (for example a `cli.php` that builds the kernel and then
  calls `run()`) is not covered. A start when the SDK loads would cover it, and would also trace every PHP command
  line process, `composer` included. It is built only if a later test drive shows that the boot is needed.
- In an untraced command, a call before the event or after the command is dropped with its trace, and a call inside
  the command that has no parent is not started (record 0043), failed or not: it sends no `traceparent`. A call under
  the span of a traced run, or under a bare application that the switch traces, has a parent and is kept. A call
  before the event or after the command has the span of the run as its parent, so it sends a `traceparent` of the
  trace that is then dropped. That matters for a call that carries trace context, such as an HTTP request; a query to
  a database does not carry it.
- A log record written before the decision has the ids of the trace that is then dropped, so it points to a trace that
  does not exist: a record before the `console.command` event, or before the `run()` of the command of a bare
  application, and every record of a run without a command that is dropped, such as `--version`.
- A span of the dropped trace that was already exported before the decision stays exported: the exporter sends a batch
  when it is full, or when the process flushes it. The decision comes at the first command event, usually
  milliseconds after the start.
- A run that ends with `exit()` inside `run()` without a rendered exception gives the package no exit code. A service
  that returns a non-zero code from its own `doRun()` without an exception and with auto exit is dropped when it has
  no command.
- The hooks of the command act for every application of a process whose span nobody took over. A tool that embeds
  Symfony Console and sets no `KBC_OTEL_TRACE_CLI=on` is untraced, whatever its commands do.
- An error that is rendered while the command runs (the error handler of FrameworkBundle does it for a fatal error)
  is not counted as a render of the run.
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
- **Opening the untraced window of an earlier record for a bare application:** record 0043 now drops every client
  span without a parent, so no window is needed.
- **Deciding the bare path in `Command::run()` for the first command that runs:** a helper that the application runs
  before the real command takes the span, drops the trace, and the real command runs without a root.
- **Deciding it by the application of the command (an `instanceof` of the application of FrameworkBundle):** it
  misses a helper that was not added to the application, and covers no other application.
- **Tracing a bare application by default:** its commands are mostly migrations and deploy scripts, which are not
  worth a trace, and nothing there says which command is a daemon. `KBC_OTEL_TRACE_CLI=on` turns it on.
- **Releasing the span of a bare application when its command runs, and exporting it unnamed:** one trace named
  `console` for every script, with no name to tell them apart.
- **Adding `list` and `help` to the default list:** they are traced in released versions, so this change alters
  nothing for them.

## Date

2026-12-07

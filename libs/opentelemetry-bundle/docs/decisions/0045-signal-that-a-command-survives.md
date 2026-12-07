# 0045. A signal fails a command only when it stops it

## Context

Records [0016](0016-status-on-abnormal-end.md) and [0017](0017-console-root-spans.md) gave a command ERROR
`terminated by signal <number>` for SIGINT, SIGQUIT and SIGTERM also when it then finished. A command can handle such
a signal, finish its work and exit with 0: `handleSignal()` returns `false`, or a listener of `console.signal` calls
`abortExit()`. A cron job that does so, to survive the stop of its pod, showed as a failure that had not happened.

## Decision

- A signal fails a command only when it ends the process while Symfony Console handles it:
  - Symfony ends the command (the `console.terminate` event has the signal): no `SignalableCommandInterface`, a
    `handleSignal()` that returns a code, also 0, or a listener of `console.signal` that leaves a code, also 0;
  - a `handleSignal()` or a listener of `console.signal` calls `exit()`.
- The spans then get ERROR `terminated by signal <number>`, as in records 0016 and 0017.
- A command that goes on is a command like any other: its status comes from its exit code and its exception. The
  signal marks no span.
- The signal is not recorded in any other way: no attribute and no event.
- Signals that Symfony Console handles beside SIGINT, SIGQUIT and SIGTERM, and commands without a root, are as in
  records 0016 and 0017.

## Why

- Only Symfony knows if the command goes on, and it decides after the listeners of `console.signal` and after
  `handleSignal()`. So the tracer sets no status at the event. It only notes the description for the spans that are
  open if the process ends there.
- The tracer takes the note back with a handler of its own in the `SignalRegistry` of Symfony, behind the handler of
  Symfony. The registry calls its handlers in order, so this one runs only when nothing before it has ended the
  process. Without it, `exit()` inside the signal handling and a later `exit()` of a command that went on look the
  same: Symfony dispatches no event for either.
- The handler is added only for a signal that a `SignalRegistry` already handles. A first handler would replace the
  default of PHP, and the signal would no longer stop the process.
- A run that `exit()` ends during the signal handling gets the status when `run()` ends: nothing else reaches its span.
- An attribute or an event for the signal: the semantic conventions have none
  ([process registry](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/registry/attributes/process.md)),
  and the work of a command that went on and succeeded is no different from any other. The application can log the
  signal that it handles.
- Tested in processes of their own with Symfony 6.4.3, 6.4.51, 7.4.24 and 8.2.0. Symfony 6.4.3 installs a closure as
  the handler of the registry, later versions `[$registry, 'handle']`: the tracer knows both.

Limits:

- A command that goes on after a signal and then calls `exit()` gets no status, also with a code that is not 0: the
  package has no exit code of such a run (record
  [0044](0044-console-root-span-starts-at-application-run.md)).
- A handler that the command adds to the `SignalRegistry` during its run comes after the one of the tracer. When it
  ends the process with `exit()`, the signal marks nothing.
- When `exit()` inside the signal handling of a command without a root ends the process, a traced command that runs
  it gets no signal status.
- A version of Symfony that installs its handler in another form would leave the note in place: a command with auto
  exit that goes on after a signal would be ERROR again. The tests of the library fail then.

## Alternatives rejected

- **Setting the status at `console.signal`, as before:** a status cannot be taken back, and the tracer does not know
  yet if the command goes on.
- **Only the signal of `console.terminate`:** an `exit()` in `handleSignal()` or in a listener would leave a stopped
  command without a status.
- **Looking for `SignalableCommandInterface`:** it does not say what `handleSignal()` returns, a listener can let any
  command go on, and the wrapper that FrameworkBundle puts around a profiled command implements it for every command.

## Date

2026-12-07

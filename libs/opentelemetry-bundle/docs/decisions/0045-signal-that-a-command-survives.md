# 0045. A signal fails a command only when it stops it

## Context

Records [0016](0016-status-on-abnormal-end.md) and [0017](0017-console-root-spans.md) gave a command ERROR
`terminated by signal <number>` for SIGINT, SIGQUIT and SIGTERM also when it then finished. A command can handle such
a signal, finish its work and exit with 0: `handleSignal()` returns `false`, or a listener of `console.signal` calls
`abortExit()`. A cron job that does so, to survive the stop of its pod, showed as a failure that had not happened.

## Decision

- For SIGINT, SIGQUIT and SIGTERM, a signal fails a command only when it ends the process:
  - Symfony ends the command (the `console.terminate` event has the signal): no `SignalableCommandInterface`, a
    `handleSignal()` that returns a code, also 0, or a listener of `console.signal` that leaves a code, also 0;
  - `handleSignal()` ends the process with `exit()`.
- The spans then get ERROR `terminated by signal <number>`, as in records 0016 and 0017.
- A command that goes on is a command like any other: its status comes from its exit code and its exception. The
  signal marks no span.
- The signal is not recorded in any other way: no attribute and no event.
- The other signals that Symfony Console handles, and commands without a root, are as in records 0016 and 0017.

## Why

- Symfony decides if the command goes on after the listeners of `console.signal` and after `handleSignal()`. A status
  cannot be taken back, so the tracer sets none at the event.
- When Symfony ends the command, it says so with `console.terminate`. When `handleSignal()` calls `exit()`, no event
  follows. A post hook on `handleSignal()` sees it: the extension `opentelemetry` runs post hooks while `exit()`
  unwinds the stack, and the call then has no value and no exception. A call that returns has a code or `false`, and
  one that is interrupted has an exception. The hook only reads: it does not change how the process reacts to a signal.
- The hook acts only for the signal of the last `console.signal` event, so a signal that Symfony gives to
  `handleSignal()` without an event is not taken for an earlier one.
- No attribute or event: the semantic conventions have none for a signal
  ([process registry](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/registry/attributes/process.md)),
  and the work of a command that went on and succeeded is no different from any other. The application can log the
  signal that it handles.
- Tested in processes of their own with Symfony 6.4.3, 6.4.51, 7.4.24 and 8.2.0, ext-opentelemetry 1.5.0, on PHP 8.2
  and 8.4.

Limits:

- A listener of `console.signal` that calls `exit()` itself marks nothing.
- A `handleSignal()` without a `console.signal` event (a signal that the application does not dispatch) that calls
  `exit()` marks nothing.
- A command that goes on after a signal and later calls `exit()` gets no status, also with a code that is not 0: the
  package has no exit code of such a run (record
  [0044](0044-console-root-span-starts-at-application-run.md)).
- When `exit()` in the `handleSignal()` of a command without a root ends the process, a traced command that runs it
  gets no signal status.

## Alternatives rejected

- **Setting the status at `console.signal`, as before:** the tracer does not know yet if the command goes on.
- **Only the signal of `console.terminate`:** an `exit()` in `handleSignal()` would leave a stopped command without a
  status.
- **A handler of the package in the `SignalRegistry` of Symfony, behind the one of Symfony, that runs when the command
  goes on:** it would also see an `exit()` in a listener, but it takes part in the signal handling. With Symfony 6.4.32
  the registry stays the handler of PHP for a signal that has no handler in the scope of the command, so the added
  handler became the only one and the process ignored SIGTERM. A handler that threw kept it from running, and in a
  process that runs many commands the handlers could pile up.
- **Looking for `SignalableCommandInterface`:** it does not say what `handleSignal()` returns, a listener can let any
  command go on, and the wrapper that FrameworkBundle puts around a profiled command implements it for every command.

## Date

2026-12-07

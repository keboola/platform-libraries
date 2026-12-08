# 0045. A signal fails a command only when it stops it

## Context

Records [0016](0016-status-on-abnormal-end.md) and [0017](0017-console-root-spans.md) gave a command ERROR
`terminated by signal <number>` for SIGINT, SIGQUIT and SIGTERM also when it then finished. A command can handle such
a signal, finish its work and exit with 0: `handleSignal()` returns `false`, or a listener of `console.signal` calls
`abortExit()`. A cron job that does so, to survive the stop of its pod, showed as a failure that had not happened.

## Decision

- The tracer only observes. It does not change what a signal does to a process: it registers no handler, wraps none and
  hooks none.
- A signal fails a command when Symfony says that it ends it: the `console.terminate` event has the signal. That is a
  command without `SignalableCommandInterface`, a `handleSignal()` that returns a code, also 0, or a listener of
  `console.signal` that leaves a code, also 0. The spans then get ERROR `terminated by signal <number>`, as in records
  0016 and 0017.
- A command that goes on is a command like any other: its status comes from its exit code and its exception. The
  signal marks no span.
- The tracer no longer listens to `console.signal`.
- The signal of a command that goes on is not recorded: no attribute and no event.
- Commands without a root are as in records 0016 and 0017.

## Why

- A returned code ends the command because of the signal, so the run is ERROR also with 0. This is intended. For
  example, a command that is building a report, gets SIGTERM, throws the report away and returns 0 from
  `handleSignal()` did not do its work: the status says so, and `process.exit.code` stays 0. A command for which the
  signal is no failure returns `false` and ends on its own.
- Symfony decides if the command goes on after the listeners of `console.signal` and after `handleSignal()`. At that
  event the tracer cannot know it, and a status cannot be taken back.
- The semantic conventions have no attribute or event for a signal
  ([process registry](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/registry/attributes/process.md)),
  and the work of a command that went on and succeeded is no different from any other. The application can log the
  signal that it handles.
- Tests in processes of their own compare what a signal does with and without the package: the exit code and how far the
  command got. Run with Symfony 6.4.3, 6.4.32, 6.4.51, 7.4.7, 7.4.24 (PHP 8.2 and 8.4) and 8.2.0 (PHP 8.4). CI runs
  neither 6.4.32 nor 7.4.7.

Limits:

- A `handleSignal()` or a listener of `console.signal` that calls `exit()` itself marks nothing: Symfony dispatches no
  event. Return the code, or call `setExitCode()`, to have the stop seen.
- A command that goes on after a signal and later calls `exit()` gets no status, also with a code that is not 0: the
  package has no exit code of such a run (record
  [0044](0044-console-root-span-starts-at-application-run.md)).
- A stop also gets no status when the leftover handler of a command that the command ran before ends the process
  (seen up to Symfony 6.4.27), when a second `Application` with its own dispatcher ends it (seen up to 6.4.32 and
  7.4.7), or when a listener of `console.terminate` calls `exit()` or stops the propagation.

## Alternatives rejected

- **Setting the status at `console.signal`, as before:** it fails every command that survives the signal.
- **A post hook on `handleSignal()` to see its `exit()`:** code in the signal handling of an application, for a stop
  that a returned code expresses.
- **A handler of the package in the `SignalRegistry` of Symfony, that runs when the command goes on:** it changed what a
  signal does. With Symfony 6.4.32 and 7.4.7 the registry stays the handler of PHP for a signal that has no handler in
  the scope of the command, so the added handler became the only one and the process ignored SIGTERM.
- **Looking for `SignalableCommandInterface`:** it does not say what `handleSignal()` returns, a listener can let any
  command go on, and the wrapper that FrameworkBundle puts around a profiled command implements it for every command.

## Date

2026-12-07

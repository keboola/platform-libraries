# 0036. An attribute that leaves a command out of console tracing

## Context

Record [0017](0017-console-root-spans.md) leaves a command without a root span while the switch
`KBC_OTEL_TRACE_CLI` is unset and the command is in the list `console.untraced_commands`. The list is in the
configuration, away from the command. A service that adds a daemon has to remember a second file, and a renamed
command silently leaves the list.

## Decision

The package has the attribute `Keboola\OpenTelemetryBundle\Console\UntracedCommand`, for classes only. A command
whose class, or a parent class of it, has the attribute gets no root span while the switch is unset, as if its
name were in the list. For an invokable command (Symfony 7.3 and newer), the class of the invokable counts too. Rule
3 of record 0017 becomes: "while the switch is unset, and the command is in the list `console.untraced_commands` or
has the attribute `#[UntracedCommand]`". The other rules stay. The switch wins over both: `on` traces a marked
command, `off` traces none.

The tracer reads the attribute when each command starts, from the command that runs, only while the switch is
unset. `[]` as the list leaves no command of the list out, but a marked command still gets no root span. A marked
command counts as a command of the list in every respect, also for signals: a signal that stops it sets no status
(record [0016](0016-status-on-abnormal-end.md)), and under the console span of contrib its units do not join that span.

~~~php
#[AsCommand('app:queue:receive')]
#[UntracedCommand]
class QueueReceiveCommand extends Command
~~~

## Why

- The command says itself that it is a daemon, in the file that a reviewer reads. A new daemon needs no change of
  the configuration, and a renamed one stays untraced.
- The list stays for the commands that a service does not own, such as `messenger:consume`, and for patterns.
- Read at runtime, the attribute is found on every command that the tracer sees: lazy commands (Symfony runs the
  real command, not its `LazyCommand`), aliases, hidden commands, invokable commands, commands named only in
  `configure()`, and commands that the application adds in code. A pass at the container build sees only services
  with a name known at build time, and has to repeat how Symfony reads names, which changed in Symfony 8.
- The check costs about 0.3 µs per command, measured with PHP 8.4 in a warm loop of 100 000 checks; the first check
  of a process was not measured. Symfony has built the command already when the tracer reads it.
- A parent class counts, so one attribute on the base class of the daemons covers them. A job that extends such a
  class is traced with the switch on.
- Tested with Symfony 6.4 and 7.4 on PHP 8.2, and in a prototype with Symfony 6.4.52, 7.4.25 and 8.2.0 on PHP 8.2
  and 8.4.

Limits:

- The attribute does not stop the spans inside the command: without a root, each of them starts a trace, as for a
  command of the list.
- An interface or a trait with the attribute does not mark the class that uses it.
- On Symfony 6.4 there are no invokable commands and no `Command::getCode()`: the class of the command decides.
- A command that a marked daemon runs is not marked by the daemon: it gets its own root, as with the list.

## Alternatives rejected

- **A compiler pass that adds the names of marked commands to the list:** it misses commands named only in
  `configure()` and commands added in code, and it has to follow the name rules of each Symfony version. It would
  save 0.3 µs per command.
- **An attribute on `execute()`:** an invokable command has `__invoke()` instead, and the decision is made once
  per command, not per call.
- **Replacing the list by the attribute:** a service cannot add an attribute to a command of another package.
- **The attribute on the class only, not inherited:** each daemon would need its own, and a new daemon on a shared
  base class would be traced by mistake.
- **A name in the namespace of OpenTelemetry:** OpenTelemetry has no such attribute. The extension knows only
  `#[WithSpan]` and `#[SpanAttribute]`.

## Date

2026-12-04

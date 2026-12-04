# 0036. An attribute that leaves a command out of console tracing

## Context

Record [0017](0017-console-root-spans.md) leaves a command without a root span while the switch
`KBC_OTEL_TRACE_CLI` is unset and the command is in the list `console.untraced_commands`. The list is in the
configuration, away from the command. A service that adds a daemon has to remember a second file, and a renamed
command silently leaves the list.

## Decision

The package has the attribute `Keboola\OpenTelemetryBundle\Console\UntracedCommand`, for classes and for methods, as
`#[AsCommand]` is (a method from Symfony 8.1, where one class can define several commands). A command that the
attribute marks gets no root span while the switch is unset, as if its name were in the list:

- **On a class:** every command of the class, and of the classes that extend it. That is the command that the class
  is, or every command that its methods define.
- **On a method:** only the command that the method defines. Its siblings in the class, and the other commands, stay
  traced. The attribute on a parent class marks the commands of the subclass, as above. An attribute on a method of a
  parent class does not reach a method that overrides it, as PHP does not inherit attributes of methods.
- **On `__invoke()`** of an invokable command (Symfony 7.4 and newer): the same as on a method, so it counts. The
  attribute on the class of the invokable counts too. Symfony allows `#[AsCommand]` on only one of them, the package
  allows both.

**A mark counts only where it is written:** on the command class and its parent classes, on the method that defines a
command (Symfony runs it as a closure of that method, and the tracer reads the method by its name), and on
`__invoke()` or the class of an invokable. A plain closure (`fn () => $this->work()`) has no attribute, and it does not
take one from the object that it belongs to: a command that runs such a closure is traced, also when the object is
marked, and the result is the same on Symfony 6.4 and on 7.4 and newer.

Rule 3 of record 0017 becomes: "while the switch is unset, and the command is in the list `console.untraced_commands` or
has the attribute `#[UntracedCommand]`". The other rules stay. The switch wins over both: `on` traces a marked
command, `off` traces none.

The tracer reads the attribute when each command starts, from the command that runs and from the code that it runs,
only while the switch is unset. `[]` as the list leaves no command of the list out, but a marked command still gets
no root span. A marked
command counts as a command of the list in every respect, also for signals: a signal that stops it sets no status
(record [0016](0016-status-on-abnormal-end.md)), and under the console span of contrib its units do not join that span.

~~~php
#[AsCommand('app:queue:receive')]
#[UntracedCommand]
class QueueReceiveCommand extends Command

class QueueCommands
{
    #[AsCommand('app:queue:receive')]
    #[UntracedCommand]
    public function receive(): int
    ...

    #[AsCommand('app:queue:purge')]
    public function purge(): int
    ...
}
~~~

## Why

- The command says itself that it is a daemon, in the file that a reviewer reads. A new daemon needs no change of
  the configuration, and a renamed one stays untraced.
- The list stays for the commands that a service does not own, such as `messenger:consume`, and for patterns.
- Read at runtime, the attribute is found on every command that the tracer sees: lazy commands (Symfony runs the
  real command, not its `LazyCommand`), aliases, hidden commands, invokable commands, commands of a method, commands
  named only in `configure()`, commands that the application adds in code, and commands that `bin/console --profile`
  wraps (the tracer reads the command inside the wrapper). Symfony 8.1 and newer register a
  command of a method as an instance of `Command` whose code is a closure of the method. `getCode()` gives that
  closure, and reflection on it gives the attributes of the method and the object (or class) that it belongs to. A
  pass at the container build sees only services
  with a name known at build time, and has to repeat how Symfony reads names, which changed in Symfony 8.
- The check costs about 0.3 µs per command, measured with PHP 8.4 in a warm loop of 100 000 checks; the first check
  of a process was not measured. Symfony has built the command already when the tracer reads it.
- A parent class counts, so one attribute on the base class of the daemons covers them. A job that extends such a
  class is traced with the switch on. This differs from `#[WithSpan]` (record [0011](0011-method-tracing.md)), which
  covers only the marked declaration, because the hook of the extension depends on which class runs first. The tracer
  reads this attribute itself, so that order cannot matter.
- Tested with Symfony 6.4, 7.4 and 8.2.0 on PHP 8.2 and 8.4, with a lazy command of a method, its alias and a marked
  class of methods in an application of FrameworkBundle on Symfony 8.2.0. Before Symfony 8.1, the tests of commands of
  methods skip with that reason, and before 7.4 also the tests that need `Command::getCode()`.

Limits:

- The attribute does not stop the spans inside the command: without a root, each of them starts a trace, as for a
  command of the list.
- An interface, a method of an interface or a trait with the attribute does not mark the class that uses it.
- Before Symfony 7.4 there is no `Command::getCode()` (and on 6.4 no invokable commands): the class of the command
  decides, and the attribute on a method has no effect.
- From Symfony 8.2, a class with `#[AsCommand]` and method commands also registers a command of its own name that
  only groups them. It
  is an instance of `Command` without code, so the attribute on the class does not mark it.
- A command that a marked daemon runs is not marked by the daemon: it gets its own root, as with the list. The same
  holds for a command whose code is a closure of the daemon.
- A command that is run with `Command::run()` raises no console event, so the tracer never sees it, and the attribute
  has no effect there. A command that is run through the application under a traced command gets no second root, as
  an HTTP sub-request gets none (rule 4 of record 0017).

## Alternatives rejected

- **A compiler pass that adds the names of marked commands to the list:** it misses commands named only in
  `configure()` and commands added in code, and it has to follow the name rules of each Symfony version. It would
  save 0.3 µs per command.
- **An attribute on classes only:** from Symfony 8.1 one class defines several commands, and a service marks one of
  them. The attribute on a method does that, and the one on the class still marks all.
- **Replacing the list by the attribute:** a service cannot add an attribute to a command of another package.
- **The attribute on the class only, not inherited:** each daemon would need its own, and a new daemon on a shared
  base class would be traced by mistake.
- **A name in the namespace of OpenTelemetry:** OpenTelemetry has no such attribute. The extension knows only
  `#[WithSpan]` and `#[SpanAttribute]`.

## Date

2026-12-04

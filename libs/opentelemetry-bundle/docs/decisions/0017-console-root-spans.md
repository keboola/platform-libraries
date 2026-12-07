# 0017. A root span for console commands, with a list of exceptions and one switch per deployment

> Record [0044](0044-console-root-span-starts-at-application-run.md) moves the start of the root span from the
> `console.command` event to `Application::run()`; the rules below decide which command keeps it.
>
> Record [0045](0045-signal-that-a-command-survives.md) replaces "also when the command then finishes" for SIGINT,
> SIGQUIT and SIGTERM: a signal fails a command only when it stops it.

## Context

`opentelemetry-auto-symfony` creates no span for a console command (1.7.1). Without one, every database query and
HTTP call of a cron job is a trace of its own. A root span does harm over a consumer or another daemon: it puts all
its work into one trace. Some processes have a root span already, started before the application runs.

Whether a command is a job or a daemon depends on how it is deployed, and one image often runs as several
deployments. Some commands are never worth a trace of their own: the consumer of Messenger, whose messages have
traces already, and the housekeeping of a build or a deployment.

## Decision

The bundle starts a `SERVER` span for a console command, named by the name of the command (never by an alias or
by the raw input), in the instrumentation scope `keboola.opentelemetry_bundle.console`. It starts none:

1. while the environment has `RR_MODE`, which RoadRunner sets for its workers
   (record [0018](0018-roadrunner-unit-per-request.md)), whatever the switch and the list say;
2. while the switch `KBC_OTEL_TRACE_CLI` is off;
3. while the switch is unset and the command is in the list `console.untraced_commands`;
4. while a valid span is current, so there is never a second root. This covers a command that another command runs.

**The switch wins over the list:** unset, the list decides; `on` traces every command, also those of the list; `off`
traces none. The list is a setting of the bundle, `keboola_open_telemetry.console.untraced_commands`: names of commands
or shell patterns (`fnmatch`: `*`, `?` and `[…]`, case sensitive), matched against the whole name of the command, not an
alias. The default is `['messenger:consume', 'cache:*', 'assets:*']`. A list in the configuration replaces the default,
also when it comes from several files. `[]` leaves no command out, and so does an empty value (`~`): every command is
then traced, `messenger:consume` included. An entry that is not a string is rejected when the container is built. The
setting is read when the container is built, so an environment variable cannot set it (the same rule as for the other
settings of the bundle).

Record [0036](0036-untraced-command-attribute.md) adds the attribute `#[UntracedCommand]`: a marked command gets no
root while the switch is unset, also with `[]`.

The switch is read when each command starts, from the environment or php.ini, in the forms of record
[0028](0028-package-owns-its-otel-defaults.md). A value that is not a boolean counts as unset, with one warning. **The
deployment of a daemon that is not in the list sets the switch to off.** When the switch cannot be read, the list
decides, as with an unset switch: no command fails on it. The bundle registers the tracer whenever `symfony/console` is
installed.

The span gets `process.exit.code` and the exception of the command. Its status is ERROR when the exit code is not 0,
with the message of the exception, or `Exit code <code>` without one. A signal changes the status as described in
record [0016](0016-status-on-abnormal-end.md): SIGINT, SIGQUIT and SIGTERM, also when the command then finishes, and
any signal that ends the command. After such a signal, the spans that are still open when the process ends get the
same status, whoever started them.

**Under a root span of the process** (rule 4), the outermost command puts `process.exit.code` and the same status on
the local root span, and records no exception event there. A local root span of a contrib instrumentation gets no
exit code and no status from the command; only a signal marks it, as above. It is never renamed
(record [0006](0006-span-ownership-and-naming.md)).

**For a command without a root by rule 1, 2 or 3**, a signal is the normal way to stop. It sets no status, on no span,
and the exit code of a command that a signal ended counts as success. The same holds for the commands that it runs.
Any other exit code but 0 still fails the span of the process.

The tracer makes its contexts current with `Context::storage()->attach()`, as contrib does, and ends its span also
when detaching fails. The tracer flushes nothing: the SDK exports when the process ends.

## Why

- Tracing every command except a list needs no setup for a job and misses no new one. The default list holds what
  is noise or a daemon in every service, so the common deployments set nothing.
- The list is configuration, so a service adds its own daemons in one file and can replace the whole list.
- One switch lets each deployment of an image overrule the list, without a rebuild: `on` where a command of the list
  is wanted, `off` for a daemon that the list does not know. `DD_TRACE_CLI_ENABLED` of dd-trace-php switches in the
  same place.
- `on` is safe for `messenger:consume`: the Messenger layer gives each message without a trace context a trace of
  its own, so the messages do not join the trace of the command (record
  [0019](0019-messenger-trace-context-in-headers.md)). A test consumes three messages without headers with the
  switch on, and gets three traces.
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

- **A daemon that is not in the list, with the switch not off, has one span over its whole life.** The work that it does
  joins that trace, also each [unit of work](0018-roadrunner-unit-per-request.md) of a loop of its own. Only a Messenger
  worker keeps its work out of it (record [0019](0019-messenger-trace-context-in-headers.md)). Stopped by a signal, the
  span of such a daemon is ERROR.
- With the switch off, no command of the process gets a root, also not those that a daemon runs. A process that
  inherits the environment inherits the switch.
- A list that misses a daemon, or a pattern that is too wide, changes what is traced without a warning. The list
  holds the names of commands, not their aliases. A marked parent class marks its subclasses
  (record [0036](0036-untraced-command-attribute.md)).
- php.ini reads an unquoted `off`, `false` or `no` as an empty value, which counts as unset, so the list decides,
  with a warning. Quote the word there, or write `0`.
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
- A command that the code of a service runs inside its own span puts its exit code on the local root span of that
  work, even in a process that goes on.

## Alternatives rejected

- **Lists built into the package only:** a service could not add its own daemons, nor remove a command. The list is
  therefore a setting, with the common commands as its default.
- **A list without a switch:** two deployments of one image could not differ without another build, and an unlisted
  daemon would put all its work into one trace. The switch stays above the list.
- **A bundle setting that turns tracing on or off** (`console.enabled`): two ways to do one thing, and the setting
  is fixed when the container is built. An image that has to be off everywhere sets the variable.
- **`messenger:consume` without a root by a rule of the code:** the same result as the default list, but it cannot be
  replaced. The list can, and the Messenger layer still protects the messages when a deployment turns the switch on.
- **A list of traced commands, such as `app:*`:** each service would have to configure it, and a new command is
  silently untraced.
- **The transaction span of the SDK:** it is named after the script, does not record the error of the command, and
  its exporter does not redact (record [0028](0028-package-owns-its-otel-defaults.md)).
- **A second root under the span of the process:** two spans for one process, and the outer one without a result.
- **A flush when the command ends:** the process ends right after, and the SDK exports then.

## Date

2026-12-01

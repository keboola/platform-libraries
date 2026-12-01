# 0017. A root span for every console command, with one switch per deployment

## Context

`opentelemetry-auto-symfony` creates no span for a console command (1.7.1). Without one, every database query and
HTTP call of a cron job is a trace of its own. A root span does harm over a consumer or another daemon: it puts all
its work into one trace. Some processes have a root span already, started before the application runs.

Whether a command is a job or a daemon depends on how it is deployed, and one image often runs as several
deployments.

## Decision

The bundle starts a `SERVER` span for every console command, named by the name of the command (never by an alias or
by the raw input), in the instrumentation scope `keboola.opentelemetry_bundle.console`. No command is special:
`messenger:consume`, `cache:*` and `assets:*` get one too. It starts none:

1. while the switch `KBC_OTEL_TRACE_CLI` is off;
2. while the environment has `RR_MODE`, which RoadRunner sets for its workers
   (record [0018](0018-roadrunner-unit-per-request.md)), whatever the switch says;
3. while a valid span is current, so there is never a second root. This covers a command that another command runs.

The switch is on by default. It is read when each command starts, from the environment or php.ini, in the forms of
record [0028](0028-package-owns-its-otel-defaults.md). **The deployment of a consumer or another daemon turns it
off.** When the switch cannot be read, the command gets a root: no command fails on it. The bundle has no setting
for the console tracer, and registers it whenever `symfony/console` is installed. A configuration with the removed
`console` key fails the build of the container, with a message that names the switch.

The span gets `process.exit.code` and the exception of the command. Its status is ERROR when the exit code is not 0,
with the message of the exception, or `Exit code <code>` without one. A signal changes the status as described in
record [0016](0016-status-on-abnormal-end.md): SIGINT, SIGQUIT and SIGTERM, also when the command then finishes, and
any signal that ends the command. After such a signal, the spans that are still open when the process ends get the
same status, whoever started them.

**Under a root span of the process** (rule 3), the outermost command puts `process.exit.code` and the same status on
the local root span, and records no exception event there. A local root span of a contrib instrumentation gets no
exit code and no status from the command; only a signal marks it, as above. It is never renamed
(record [0006](0006-span-ownership-and-naming.md)).

**For a command without a root by rule 1 or 2**, a signal is the normal way to stop. It sets no status, on no span,
and the exit code of a command that a signal ended counts as success. The same holds for the commands that it runs.
Any other exit code but 0 still fails the span of the process.

The tracer makes its contexts current with `Context::storage()->attach()`, as contrib does, and ends its span also
when detaching fails. The tracer flushes nothing: the SDK exports when the process ends.

## Why

- Tracing every command, and listing the exceptions, needs no setup for a job and misses no new one.
- One switch lets each deployment of an image decide, without a rebuild: on for a cron job, off for a consumer.
  `DD_TRACE_CLI_ENABLED` of dd-trace-php switches in the same place.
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

- **A daemon whose deployment leaves the switch on has one span over its whole life.** The work that it does joins
  that trace, also each [unit of work](0018-roadrunner-unit-per-request.md) of a loop of its own. Only a Messenger
  worker keeps its work out of it (record [0019](0019-messenger-trace-context-in-headers.md)). Stopped by a signal,
  the span of such a daemon is ERROR.
- With the switch off, no command of the process gets a root, also not those that a daemon runs. A process that
  inherits the environment inherits the switch.
- php.ini reads an unquoted `off`, `false` or `no` as an empty value, which leaves the switch on, with a warning.
  Quote the word there, or write `0`.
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

- **Lists of commands without a root** (`messenger:consume`, `cache:*` and `assets:*` built in, and a bundle setting
  for the daemons of a service): the container holds the lists, so two deployments of one image cannot differ without
  another build; a daemon that nobody listed puts all its work into one trace; and which commands are noise differs
  between services.
- **A bundle setting beside the switch** (`console.enabled`): two ways to do one thing, and the setting is fixed
  when the container is built. An image that has to be off everywhere sets the variable.
- **`messenger:consume` without a root by itself:** a rule for one kind of daemon. The switch covers all of them, and
  the Messenger layer protects the messages of a consumer that forgot it.
- **A list of traced commands, such as `app:*`:** each service would have to configure it, and a new command is
  silently untraced.
- **The transaction span of the SDK:** it is named after the script, does not record the error of the command, and
  its exporter does not redact (record [0028](0028-package-owns-its-otel-defaults.md)).
- **A second root under the span of the process:** two spans for one process, and the outer one without a result.
- **A flush when the command ends:** the process ends right after, and the SDK exports then.

## Date

2026-12-01

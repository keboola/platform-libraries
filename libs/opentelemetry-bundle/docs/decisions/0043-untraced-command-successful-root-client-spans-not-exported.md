# 0043. Untraced console command: successful root client spans are not exported

## Context

A console command without a root span (record [0036](0036-untraced-command-attribute.md): the list
`console.untraced_commands`, the attribute `#[UntracedCommand]`, or `KBC_OTEL_TRACE_CLI=off`) is usually a daemon or
a housekeeping job. The instrumentations still make a client span for each HTTP call and each query it runs. With no
span around them, each is a root span, a trace of its own. Record [0040](0040-messenger-worker-successful-root-client-spans-not-exported.md)
drops these in a Messenger worker, but a queue consumer or a metrics job that is not a Messenger worker was left out.
In a test drive, one such job sent about 120 loose database spans in 30 minutes, and consumers kept their poll
requests and queries as roots.

## Decision

- The `otlp` exporter also drops a span when **all** of these hold:
  - the span has no parent, its kind is `CLIENT`, and its status is not `ERROR` (the rule of record 0040);
  - it **ended** while a console command without a root span was running.
- Which commands count: those that get no root span because of the list, the attribute or the switch. A command of a
  RoadRunner worker (`RR_MODE`) does not count, and neither does any traced command. A command that another command
  runs counts too. A counter, not a flag, tells when the outermost one has ended.
- The tracer records the start and the end of each such run, in nanoseconds since the epoch, in `UntracedCommands`.
  The filter compares the end time of a span with these runs. It does not ask whether a command runs at the time of
  the export: a short command exports at the end of the process, after the command has ended, and a flag would
  already be clear.
- A span that ends before the command starts or after it ends is kept. That includes work in a shutdown function,
  unless the code sets the end time of a span: such a span is kept or dropped by that time, not by the moment when it
  ended. A command that calls `exit()` fires no end event, so the first shutdown function of the package closes the
  run that is still open, before the shutdown functions that the application registers after Composer loads the
  package.
- The runs that ended before the oldest span of an export are forgotten: spans reach the exporter in the order in
  which they ended, so none of them can match a run that ended earlier.
- Failed calls, spans with a parent, and every root span of another kind stay.
- There is no switch.

**Rule for services:** a service gets its own spans back inside an untraced loop by wrapping the unit of work in a
span of kind `INTERNAL` or `CONSUMER`, never `CLIENT`. A root span of any other kind is exported, and the calls inside
it have a parent, so they are exported with it. A span made without a kind is `INTERNAL`.

## Why

- An untraced command is untraced because its work is not one trace. A call that has no unit around it says nothing
  about any work, and a backend names it "Unknown operation".
- The rule is the one of record 0040, which is already in use. The time window only widens the answer to
  "is this a daemon" from Messenger workers to the commands that the service has marked itself.
- A collector cannot save the work of the process: when the data reaches it, the process has sent it.

What is lost:

- The latency and count of successful calls and queries that an untraced command makes outside any span of its own.
- A call that an untraced command makes before its first command event or after the last one, such as the lock that a
  service takes around `doRun()`, is not covered: its time is outside the run.
- The parent of a trace in another service. The instrumentation sends the context of the client span with the request
  before the exporter drops the span, so the `SERVER` span of a service that has tracing (a call to a Keboola service,
  not a queue or a database) has a parent that is never exported, and the trace shows no root. A service that wants the
  trace whole wraps the call in a span of kind `INTERNAL` or `CONSUMER`.
- A job whose span is made as a root `CLIENT` span: it must use `INTERNAL` or `CONSUMER`.
- A failure that does not set `ERROR`.

Tested: the filter with runs that have ended, are open, and are nested; a command that runs another one through the
console events; a command that calls `exit()`, in a process; a `RR_MODE` command; the switch off; a span that ends
after the command. Not tested: a daemon under a real batch processor.

## Alternatives rejected

- **A flag that is on while a command runs:** a short command exports after the flag is clear.
- **A switch from the start:** nobody asked for the calls, and records 0040 and 0023 have none either.
- **Dropping every root span of an untraced command:** it would remove the job spans of the service.
- **Making the daemon a trace:** one trace that never ends, the reason for record 0017.

## Date

2026-12-07

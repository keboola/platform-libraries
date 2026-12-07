# 0043. A client span without a parent is never exported

## Context

The instrumentations make a client span for each HTTP call and each query. Most of them run inside a span of the
application: the request of a web server, a command, a message. Some do not: the poll of a queue, the call of a daemon
that has no root span (record [0017](0017-console-root-spans.md)), the work of a shutdown function, a query of a
metrics job. Each of these is a root span, a trace of its own, with no span of the application around it and no name
that says what the work was.

Record [0040](0040-messenger-worker-successful-root-client-spans-not-exported.md) dropped the successful ones in a
Messenger worker. A test drive then showed the same spans in console commands that are not Messenger workers (about
120 loose database spans in 30 minutes for one job, and the poll requests of queue consumers), and the failed ones
stayed as orphans in every process. A backend names operations by span kind and root position, so every one of them
fills the operation list of the service as "Unknown operation" and skews its latency.

## Decision

The `otlp` exporter drops every span whose kind is `CLIENT` and which has no parent: no valid parent span context,
local or remote. This holds in every process, for web requests, console commands (traced or untraced), Messenger
workers and RoadRunner workers, and whatever the status of the span. There is no switch.

This replaces the rule of record 0040, which dropped only the successful ones, and only in a Messenger worker.
`console` and `otlp/stdout` export every span.

**Rule for services:** a call is exported when a span of the application surrounds it. Wrap the work in a span of kind
`INTERNAL`, `CONSUMER` or `SERVER` (never `CLIENT`): a root span of any of these kinds is exported, and the calls
inside it have a parent, so they are exported with it. A span made without a kind is `INTERNAL`. This includes a unit
of a daemon, a job, and a call in a shutdown function that the service wants to see. `#[WithSpan]` with the kind
`CLIENT` on a method that nothing surrounds is dropped like any other.

## Why

- A client span with no parent describes a call, not work. It has no operation to name and no trace to join. Keeping
  only the failed ones would still fill the operation list with the errors of the polls.
- One rule for every process is simple to state and test. The earlier rules needed state: whether a worker runs, and
  which commands are untraced, and a span is exported after the command that made it has ended.
- A collector cannot save the work of the process: when the data reaches it, the process has already sent it.

What is lost:

- The latency and count of the calls and queries that no span surrounds, in the successful and in the failed case. A
  failed call outside a span is visible only in the logs of the service, if it logs it.
- The ends of work that nothing surrounds: the work of a shutdown function, the acknowledgement of a batched
  message that a flush settles outside a message. The lock around `doRun()` of a console command is inside the trace
  of the command (record [0044](0044-console-root-span-starts-at-application-run.md)).
- The parent of a trace in another service. The instrumentation sends the context of the client span with the request
  before the exporter drops the span, so the `SERVER` span of a service that has tracing has a parent that is never
  exported, and the trace shows no root. This is a known gap. A fix has to decide at the start of the span, which the
  exporter cannot do. A service that wants the trace whole wraps the call in a span of the kinds above.
- `#[WithSpan]` and `Spans::traceMethod()` spans of kind `CLIENT` that have no parent. The filter looks at the span
  itself, so the spans inside it are exported, with a parent that never arrives; the context of a `PRODUCER` span
  inside also goes to the consumer. The instrumentations of the package do not make such a tree.

Tested: the filter for a root client span that succeeded and that failed, for one with a local and a remote parent,
and for root spans of every other kind; a simulated web request, with a hand-made `SERVER` span, with a call inside it and one after it; a Messenger worker; a
console command that is traced, in the list, with the switch off, run by RoadRunner, and run by another command. Not
tested: a daemon under a real batch processor, and the effect on a collector or a backend.

## Alternatives rejected

- **Only the successful root client spans (record 0040, extended to untraced commands):** needs process state and
  a time window, because a short command exports after it ended, and leaves the failed ones as orphans.
- **A switch:** record 0040 had none, and the user decided that the rule has none either.
- **Dropping the span when it starts, so no context is sent:** it needs a sampler or a processor that knows the parent
  at the start. Not done here; a separate investigation looks at it.
- **A root span of its own around every untraced command:** one trace that never ends for a daemon, the reason for
  record 0017.

## Date

2026-12-07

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

A span of kind `CLIENT` with no parent (no valid parent span context, local or remote) is not made, and the `otlp`
exporter drops one that is made anyway. This holds in every process, for web requests, console commands (traced or
untraced), Messenger workers and RoadRunner workers, and whatever the status of the span. There is no switch.

This replaces the rule of record 0040, which dropped only the successful ones, and only in a Messenger worker.

Two parts do it:

- **At the start.** The package sets `OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY` to `kbc_spankind`. It is the strategy
  `spankind` of the SDK (record [0028](0028-package-owns-its-otel-defaults.md)), minus its rule for `CLIENT` spans
  (record [0051](0051-nested-client-spans-are-exported.md)), with one more rule: for a `CLIENT`
  span, the span is suppressed when the parent context holds no valid span. A suppressed span is the invalid span of
  its parent, so nothing is exported and the propagator sends no `traceparent`. A span inside it that is not a client
  span starts a trace of its own, with no missing parent. The classes are in `src/Sdk/Suppression/` and use only the
  public experimental types of the SDK.
- **At the export.** `RootClientSpanFilterExporter` stays as a stateless backstop. It drops the same spans when another
  strategy is set, and for spans from a tracer that the strategy does not reach. Only the `otlp` exporter filters:
  `console` and `otlp/stdout` export every span that is made.

If the loader of the strategy cannot be registered, the package falls back to `spankind` and warns, because a name
without a loader makes the whole tracer provider do nothing. The fallback does not apply when the environment sets
`kbc_spankind` itself: then the provider does nothing, but registration fails only when an SDK class is missing, which
no allowed version does. No test makes the registration fail, as only test code can. If the process starts with another
strategy in the environment or php.ini, the package warns too; a value that a framework loads later (such as from
`.env`) turns the rule off without a warning. The start rule is then off, and the backstop drops the spans, with the gap
below.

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
- The call itself: a root client call is made with no `traceparent`, so the service it calls starts a trace of its own.
  A service that wants the trace whole wraps the call in a span of the kinds above.

Only when another strategy is set (the start rule is off, the backstop works):

- The parent of a trace in another service. The context of the client span goes with the request before the exporter
  drops the span, so the called service has a parent that is never exported, and its trace shows no root.
- `#[WithSpan]` and `Spans::traceMethod()` spans of kind `CLIENT` that have no parent. The filter looks at the span
  itself, so the spans inside it are exported, with a parent that never arrives; the context of a `PRODUCER` span
  inside also goes to the consumer.

Risk: `SpanSuppressionStrategy`, `SpanSuppressor` and `SpanSuppression` are `@experimental` in the SDK, and the bundle
allows `open-telemetry/sdk ^1.17`. A release can change them. The jobs that install the lowest versions of the
dependencies run these tests.

Tested: the real SDK in a process, for a root client span that gets no span and no `traceparent`, for Guzzle (sync and
async) and Symfony HttpClient calls without a parent, whose requests a server records without a `traceparent` (with the
`console` exporter, so the filter plays no part), for Messenger headers inside a root client span, for a local and a
remote parent (kept and propagated), for a client span inside a client span (both made, record [0051](0051-nested-client-spans-are-exported.md)), for `INTERNAL` and
`PRODUCER` spans inside a suppressed one (new trace), for another strategy in the environment (warning, span made,
dropped at the export), and by removing the rule. The filter for a root client span that succeeded and that failed, for
one with a local and a remote parent, and for root spans of every other kind; a simulated web request, with a hand-made
`SERVER` span, with a call inside it and one after it; a Messenger worker; a console command that is traced, in the
list, with the switch off, run by RoadRunner, and run by another command. Not tested: a daemon under a real batch
processor, and the effect on a collector or a backend.

## Alternatives rejected

- **Only the successful root client spans (record 0040, extended to untraced commands):** needs process state and
  a time window, because a short command exports after it ended, and leaves the failed ones as orphans.
- **A switch:** record 0040 had none, and the user decided that the rule has none either.
- **A sampler that drops the span:** a dropped span still has a valid context, so the request carries a `traceparent`
  with the flag "not sampled". A service with `always_on` records an orphan under it, and one with a parent-based
  sampler drops its whole trace.
- **The start rule alone, without the filter:** a service can set another strategy, and a tracer that the rule does not
  reach still makes root client spans.
- **A root span of its own around every untraced command:** one trace that never ends for a daemon, the reason for
  record 0017.

## Date

2026-12-07

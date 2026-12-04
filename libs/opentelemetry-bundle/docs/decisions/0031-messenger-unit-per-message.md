# 0031. Messenger: each message is one unit of work

## Context

A `messenger:consume` worker handles many messages in one PHP process. The package exports at the end of a unit of
work (record [0012](0012-export-at-unit-end-with-circuit-breaker.md)), and a scope that nothing detaches stays for
all later messages. Both need a point after each message.

## Decision

- A listener begins a unit (`UnitBoundary`, record [0018](0018-roadrunner-unit-per-request.md)) on
  `WorkerStartedEvent`. On each `WorkerRunningEvent` it ends the unit and begins the next one, and on
  `WorkerStoppedEvent` it ends the last one. It runs after the other listeners (priority -4096).
- The units are inside the scope that removes the span around the worker
  (record [0019](0019-messenger-trace-context-in-headers.md)), so the end of a unit leaves it in place.
- Units are kept per worker. A worker that runs inside another one ends only its own units, and an inner worker that
  failed without saying that it stopped is ended first, so units always end in the reverse order of their start.
- `messenger.enabled: false` turns it off. It is read when the container is built. It does not affect the link
  between sender and consumer (record [0019](0019-messenger-trace-context-in-headers.md)).

## Why

- `WorkerRunningEvent` fires after each message, whatever became of it, and each time an idle worker found nothing.
  `WorkerStoppedEvent` follows the last flush of the batch handlers, which none of the others does.
- The events are public API of Messenger, so no hook is needed.

Tests: Symfony Messenger 6.4.3, 6.4.51, 7.4.24 and 8.2.0, with the real SDK, the defaults of the package and a
collector.

| Case | Result |
|---|---|
| 40 messages, 8 of them retried, then idle runs, in-memory transport | one export for each of the 48 handlings, none for an idle run |
| 40 messages, half of them leaking a scope, some retried | after each run only the scopes of the worker's start are left |
| A worker with the console instrumentation that contrib proposes (record [0025](0025-contrib-console-instrumentation.md), a stand-in) | each message in the trace of its sender |

Costs:

- An export takes place between two messages. Its time was not measured with a consumer. With a collector that does
  not answer, a worker waits 200 ms once in 30 s (record [0012](0012-export-at-unit-end-with-circuit-breaker.md)).
- An instrumentation that traces how a transport polls, such as PDO for the Doctrine transport (seen in the tests),
  makes spans in every run of an idle worker, each a trace of its own, and they are exported after each run. The
  successful root client spans of a worker, such as the polls of an HTTP transport and the queries of the Doctrine
  transport, are the exception: the `otlp` exporter drops them (record
  [0040](0040-messenger-worker-successful-root-client-spans-not-exported.md)). An idle run exports no span of that
  kind, and exports nothing when it has no other span.
- With Messenger 8.2, a worker with a batch handler that holds an unfinished batch asks it to flush in each idle
  run. The instrumentation traces that as a root `CONSUME` span without work, so each idle run exports one small
  trace until the batch is handled. 6.4 and 7.4 do not do this.
- A consumer that is killed loses the spans of the current message.
- A message with more than 2048 spans exports during its work too.
- A handler that leaves a scope attached also leaves the `CONSUME` span open, because the instrumentation ends the
  span of the scope on the top of the stack (read in its code).
- With `--concurrency` above 1 (Messenger 8.2) the handlers run in child processes, which have no worker, so there
  is no export per message there: in a test with 4 messages and concurrency 2, there were fewer exports than
  messages (see record [0019](0019-messenger-trace-context-in-headers.md)).

## Alternatives rejected

- **A flush on `WorkerMessageHandledEvent` and `WorkerMessageFailedEvent`:** the spans of the acknowledgement and of
  later listeners wait for the next message, and a vetoed message or one that a batch holds gets no flush.
- **A bus middleware:** it also runs for messages that are handled in the process that sends them, and a service may
  have several buses.
- **One long unit per worker:** everything is exported when 2048 spans are reached or the worker ends.

## Date

2026-12-01

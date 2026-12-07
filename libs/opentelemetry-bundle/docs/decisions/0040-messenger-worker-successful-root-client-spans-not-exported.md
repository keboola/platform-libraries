# 0040. Messenger worker: successful root client spans are not exported

## Context

A transport polls its queue: SQS, Pub/Sub and Service Bus over HTTP, the Doctrine transport with database queries.
The instrumentations make a client span for each request or query. The worker has no span around it while it runs
(record [0019](0019-messenger-trace-context-in-headers.md)), so each poll is a root span, a trace of its own, and the
worker exports it after each run (record [0031](0031-messenger-unit-per-message.md)).

Measured on a consumer of one service, over one hour per stack: the polls were about 28 % of its spans, each took
several seconds on average (long polling), and an idle worker made one export request per poll. A backend that names
operations by span kind and root position, such as Dash0, shows every root client span as "Unknown operation". The
polls then fill the operation list of the service, and their duration skews its latency, while the work of the
messages is not visible as an operation.

## Decision

Record [0043](0043-root-client-spans-not-exported.md) replaces this rule: the package drops
every root client span, successful or failed, in every process. Release 0.2.0 has the rule below. The text stays as the
reasons of the first step.

- Before export, the package drops a span when **all** of these hold:
  - the process runs a Messenger worker: `WorkerContextListener` records it on `WorkerStartedEvent` and clears it on
    `WorkerStoppedEvent`, so it stays on until the last worker has stopped;
  - the span has no parent: no valid parent span context, local or remote;
  - its kind is `CLIENT`;
  - its status is not `ERROR`.

  The rule goes by kind, not by protocol: it also drops the successful root `PDO` spans of the Doctrine transport
  (auto-pdo makes every span a client span), and any other successful root client span that the worker makes.
- An export that is left with no spans sends no request.
- The filter stands in the export chain next to the one of record [0023](0023-drop-successful-pdo-helper-spans.md),
  before redaction, so no time is spent on dropped spans. Only the `otlp` span exporter filters: `console` and
  `otlp/stdout` export every span.
- **There is no switch.** Add one, such as an environment variable of the kind that record
  [0023](0023-drop-successful-pdo-helper-spans.md) uses, when a deployment needs the polls.
- The state "a worker runs" is process state, held in `MessengerWorkers`: the exporter is built before the container.
- The state is read when the spans are exported, not when they end. With units of work (record
  [0031](0031-messenger-unit-per-message.md)) the last export of a worker comes before the flag clears. With
  `messenger.enabled: false` there are no units: the spans wait for the batch processor or for the end of the process,
  and spans exported after the worker has stopped keep their polls.
- Kept: every failed poll, and everything inside a message, because its spans have a parent.

This is the second case where the package removes spans (the first is record
[0023](0023-drop-successful-pdo-helper-spans.md)). It does not rename any (record
[0006](0006-span-ownership-and-naming.md)). The decisions of records 0019 (polls join no trace of the command) and
0031 (one unit per message) do not change; they only link here.

## Why

- Most polls of an idle worker find nothing, and the transport and the queue have their own metrics.
- A collector cannot save the work of the worker: when the data reaches it, the worker has already encoded and sent
  it. With the filter, an idle worker sends nothing.
- The rule is narrow: a span of a message has a parent, so it stays; a failed poll has `ERROR`, so it stays.
- A kind other than `CLIENT` is never touched: a root `INTERNAL`, `SERVER`, `CONSUMER` or `PRODUCER` span is exported.

What is lost:

- The latency and the count of successful polls.
- The acknowledgement span of a message that has no trace context: it is a root client span too.
- The acknowledgement of a batched message that a flush outside a message settles: an idle run, the timer of 30 s or
  the stop of the worker. No message context is current then, so the call of the transport is a root client span.
- The poll queries of the Doctrine transport, and any other successful root client span that is not an HTTP poll.
- A successful call outside a message, such as one that fetches metadata or credentials.
- In Datadog, the request count of the client spans (`trace.http.client.request.hits`) of a consumer: the statistics
  come from the spans that the collector gets.
- A poll that fails without an `ERROR` status, such as a response with a 2xx status that the transport then cannot
  decode. The HTTP instrumentations set `ERROR` on 4xx and 5xx responses, so those polls stay.

Tested with a real transport: a consumer on the Doctrine transport (SQLite) exports only the failed poll query, and
none of its spans is in the trace of the command. Not tested: a transport over HTTP with long polls. The tests of the
listeners and the filter use client spans made by hand.

## Alternatives rejected

- **A root span of its own around the polling** (client or internal): it needs a hook around `ReceiverInterface::get()`,
  which Messenger has no event for, and the span would still be a root client span or add spans.
- **A span only when a message arrived:** it needs the decoded message before the span ends, and a link per message.
- **A filter in the collector:** saves ingest, but not the work of the worker. A rule that fits one service would
  remove the root client spans of other services if it were shared.
- **A switch from the start:** nobody asked for the polls. It costs a setting to document and to test.

## Date

2026-12-04

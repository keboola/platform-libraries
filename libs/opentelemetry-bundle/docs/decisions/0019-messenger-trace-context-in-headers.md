# 0019. Messenger: the trace context of the sender travels in a transport header

## Context

A message leaves one process and is handled in another one, often much later. Without the trace context of the
sender, the consumer starts a new trace. The Messenger instrumentation of
[`opentelemetry-auto-symfony`](https://github.com/open-telemetry/opentelemetry-php-contrib/tree/main/src/Instrumentation/Symfony)
makes the `DISPATCH`, `SEND` and `CONSUME` spans, but leaves the propagation to the transport.

The package configures itself (record [0028](0028-package-owns-its-otel-defaults.md)), so a service must not have
to change its transports or serializers. Producers and consumers are deployed one at a time and rolled back, so a
consumer without the package must not lose a message.

## Decision

- A decorator of the Messenger serializer, `TraceContextSerializer`, adds the W3C `traceparent` and `tracestate` of
  the current span to the headers of the encoded message. It adds no other propagation field.
- A compiler pass wraps the serializer of **every** transport of `framework.messenger.transports`, also a serializer
  of the application. `messenger.propagation: false` turns this and the listener below off. It is read when the
  container is built.
- The decorator adds headers only to a result with a string `body` and with `headers` absent or an array, the shape
  that Messenger documents. Any other result passes through. `PhpSerializer`, the default, returns no `headers` key,
  so an absent one is added.
- On decode, the context goes into a stamp that is never sent (`NonSendableStampInterface`). A failure of the inner
  serializer is passed on unchanged. The values may be strings or lists, and in double quotes.
- A listener makes the context current around the work on a message: from `WorkerMessageReceivedEvent` to
  `WorkerRunningEvent`, so that the `CONSUME` span is a child of the span of the sender.
- It also makes the context of a message current while the listeners of its outcome run
  (`WorkerMessageHandledEvent`, `WorkerMessageFailedEvent`, priorities 1000 to -1000), around the listeners that send
  a failed message again or to a failure transport. A retry therefore stays in the trace of its message, also when a
  batch handler gives its outcome while another message is being handled.
- The scopes are detached in the reverse order of their start, inside the unit of work of the message
  (record [0031](0031-messenger-unit-per-message.md)).
- **The span around a worker never gets the work of that worker**, such as the root span of `messenger:consume`
  while `KBC_OTEL_TRACE_CLI` is on (record [0017](0017-console-root-spans.md)). A second listener removes the span
  from the context when the worker starts, and restores it when the worker stops. So what the worker does between two
  messages, such as the polling of a transport or the flush of a batch handler while idle, joins no trace of the
  command. This listener is registered whatever `messenger.enabled` and `messenger.propagation` say. Its scope is
  around the units of work (record [0031](0031-messenger-unit-per-message.md)): attached before the first one and
  detached after the last one.
  The polls of a transport, HTTP requests or database queries, are root spans because of this. Record
  [0040](0040-messenger-worker-successful-root-client-spans-not-exported.md) keeps the successful ones out of the
  export.
- The listener of the messages removes a span too before it makes the context of a message current, so a message
  without a context, or with one that cannot be read, starts a new trace, also when a handler before it left a span
  current. Only the span is removed: the other values of the context stay.
- **Temporary:** a message without a `traceparent` header may carry the context in a `SerializerStamp` with the
  context key `datadog`, as dd-trace-php 1.5 and newer
  [sends it](https://github.com/DataDog/dd-trace-php/blob/master/src/DDTrace/Integrations/SymfonyMessenger/SymfonyMessengerIntegration.php).
  The package only reads it. Remove this when no producer with that tracer is left.

## Why

- Headers are the place that Messenger transports give to metadata. `PhpSerializer` reads only `body`, and the
  Symfony Serializer reads `type`, `Content-Type` and `X-Message-Stamp-*`, so a consumer without the package decodes
  the message as before: nothing is lost in a rollout or a rollback, and no second step is needed.
- A stamp on the received message is dropped by the serializers on every send, so a retry never repeats an old
  context. It gets the context of the span that sends it.
- Wrapping the serializer of each transport, not a serializer service, covers every serializer without a setting in
  the service. A serializer that only decodes messages of another producer behaves as before: its `encode()` is
  called first and still throws.
- The context has to stay until after the retry listener: with a detach before it, the retried message starts a new
  trace.

What the traces look like, with the defaults of the package:

- The span suppression strategy `spankind` leaves no `SEND` span inside a `DISPATCH` span, as both are producer
  spans. The header of a first send holds the `DISPATCH` span. A retry and a send to a failure transport are not
  dispatched, so they have a `SEND` span, a child of the span of the message that failed.
- A message without a context gets no parent from the package: it starts a new trace, whatever runs the worker, a
  command with a root span included. A message with a context continues the trace of its sender.
- `messenger:consume` is in the default list of commands without a root span (record
  [0017](0017-console-root-spans.md)). A deployment that traces it, with `KBC_OTEL_TRACE_CLI` on or a list without
  it, gets a span over the whole command, which without the rule above would take every message without a context,
  and every query of the transport, into one trace. A span of the context stays out of the way also when something else than the console tracer started it.
- A root context instead of removing the span would drop the other values of the context for every message, such as
  a configuration of the SDK that the application holds there. In a test of the listener that holds the propagator in
  the context, the context of the sender was then no longer read.

Tests of the package: Symfony Messenger 6.4.3, 6.4.51, 7.4.24 and 8.2.0, PHP 8.2 and 8.4, extension 1.5.0,
sdk 1.18.0, auto-symfony 1.7.1.

| Case | Result |
|---|---|
| `messenger:consume` on the in-memory transport (serialized) and on the Doctrine transport (SQLite), PHP serializer and Symfony Serializer (JSON) | `CONSUME` is a child of the sender's `DISPATCH`, in one trace |
| Doctrine transport, a serializer that ignores headers and stamps | linked: the transport keeps the headers |
| A transport that sends only the body | the message is handled, in a new trace |
| Producer or consumer without the propagation | the message is handled, in a new trace |
| `KBC_OTEL_TRACE_CLI` on, 3 messages without headers, in-memory and Doctrine transport | 3 `CONSUME` spans without a parent, in 3 traces; the span of the command is alone in its trace |
| The same with headers | each `CONSUME` is a child of its sender's `DISPATCH`; the span of the command is alone in its trace |
| `KBC_OTEL_TRACE_CLI` on, Doctrine transport, 3 messages without headers, with `messenger.propagation`, `messenger.enabled` or both off | the same: 3 traces, and the span of the command is alone in its trace |
| `KBC_OTEL_TRACE_CLI` on, Doctrine transport without a message | the queries of the polling are not in the trace of the command |
| Retry, then the failure transport | one trace, each send a child of the span of the message before it |
| Batch handler with failing messages, full batches | each retry in the trace of its own message |
| The headers of the PHP serializer through the code of the SQS, Pub/Sub, Azure Service Bus, Doctrine and in-memory transports, with the queues of the first three replaced in the test | a consumer with the package gets the context, one without it decodes the message |

A prototype of the same design was also run against LocalStack (SQS), the Pub/Sub emulator and, one round trip each
on Messenger 6.4.51 and 7.4.24, Azure Service Bus: the headers arrived, and a consumer without the prototype handled
the messages. Azure Service Bus returns the value in quotes, which `TraceContextPropagator` rejects, so the package
removes them. This was not repeated with the code of the package.

Limits:

- A worker that throws does not say that it stopped, so the context without the span stays current. What the same
  process does afterwards, such as code that catches the exception inside a command, has no parent span from around
  the worker.
- The retry of a message without a context is not in the trace of that message: its `SEND` span starts a trace.
- A worker that code runs inside a span of its own, such as a command that drains a queue, gives its messages and
  its polling no parent from that span.
- **A transport that drops headers**, for example a custom transport that sends only the body, starts a new trace
  for every message. Nothing fails and nothing warns.
- **A serializer whose result has another shape** is left alone, with the same effect.
- **`messenger:consume --concurrency` above 1** (Messenger 8.2) runs the handlers in child processes, which get no
  context: tested once with 8.2.0, amphp/parallel 2.4.0, concurrency 2 and the Doctrine transport on SQLite. All 4
  messages were handled, none of the 4 `CONSUME` spans had a parent. The warning of PHP "Access to not initialized
  OpenTelemetry context in fiber" was seen in one setup, also with `messenger.enabled` and `messenger.propagation`
  off. Its source was not traced.
- **Batch handlers:** the spans of the work on a batch belong to the trace that is current when the batch is
  flushed: that of the message that filled it, or none when an idle or stopping worker flushes it. They are not
  linked to the other messages of the batch. The acknowledgements of the messages of a full batch are in the trace of
  the message that filled it too, not each in its own (seen with the Doctrine transport and Messenger 7.4).
- **SQS** allows 10 message attributes. The headers are attributes, so a serializer that already uses 9 or 10 can no
  longer send.
- **SQS FIFO queues with Messenger 6.4 or 7.4:** when the message has no `AmazonSqsFifoStamp` with a deduplication
  id, the transport makes the id as a hash of the body **and the headers**:
  `symfony/amazon-sqs-messenger`
  [6.4.51, `Transport/Connection.php` line 383](https://github.com/symfony/amazon-sqs-messenger/blob/v6.4.51/Transport/Connection.php#L383),
  [7.4.24, line 440](https://github.com/symfony/amazon-sqs-messenger/blob/v7.4.24/Transport/Connection.php#L440).
  Each send has another `traceparent`, so two identical messages are no longer deduplicated. The service sets its
  own deduplication id with that stamp, or `messenger.propagation: false`, which turns the propagation off for all
  its transports; there is no setting for one transport. 8.2.0 makes a random id
  ([line 550](https://github.com/symfony/amazon-sqs-messenger/blob/v8.2.0/Transport/Connection.php#L550)), so it
  deduplicates no identical messages by itself. This was read in the code, not tested against a queue.
- **Azure Service Bus** with the HTTP client of Symfony: the HttpClient instrumentation writes its own `traceparent`
  into the request, over the header of the package. The parent of `CONSUME` is then the HTTP span of the send, in the
  same trace (seen with the prototype).
- A producer decides the sampling flag and the trace id that the consumer continues. The signature of messages that
  Messenger 7.4 adds does not cover these headers.

## Alternatives rejected

- **A built-in `SerializerStamp` with a key of the package**: the Symfony Serializer
  uses such stamps itself. It encodes the message body with the context of the last one and decodes with that of the
  first, so a stamp of the package has to be merged with those of the application, or it changes how the message is
  written. Serializers that keep no stamps lose it. A header touches neither the body nor the stamps.
- **A stamp class of the package that is sent:** a consumer without the class cannot decode a `PhpSerializer`
  message, and the receivers of Messenger delete a message that they cannot decode.
- **A second element in the message body:** a consumer that checks the shape of the body would fail.
- **Wrapping only the serializers of Symfony, with lists of transports to include and exclude:** a service with a
  serializer of its own would need a setting.
- **Decorating the serializer services:** a serializer used for several transports, or built by a factory, is easy
  to miss.
- **Detaching on `WorkerMessageHandledEvent` and `WorkerMessageFailedEvent` only:** neither fires for a message that
  a listener vetoes or that a batch handler holds, and with batch handlers the outcome of one message comes while the
  context of another one is current.

## Date

2026-12-01

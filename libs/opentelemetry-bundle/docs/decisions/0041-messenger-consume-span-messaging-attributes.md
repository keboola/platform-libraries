# 0041. Messenger: the `CONSUME` span gets the attributes of the semantic conventions for messaging

## Context

The instrumentation of `opentelemetry-auto-symfony` starts a `CONSUME <class>` span of kind CONSUMER around each
message that is dispatched with a `ReceivedStamp`: a message that a worker received from its transport, or one that a
`sync://` transport hands to the bus. It sets `code.*` and `symfony.messenger.*` attributes and nothing of the semantic
conventions for messaging. A backend that derives the name of an operation from these attributes finds nothing to
derive it from, and shows the span as an operation without a name. The backends read different keys: one reads the
current ones (`messaging.operation.type`, `messaging.operation.name`, `messaging.destination.name`), another reads
only the deprecated `messaging.operation`.

Record [0006](0006-span-ownership-and-naming.md) lets the package add attributes to a span of an instrumentation, and
forbids renaming it.

Rule 4 of that record keeps custom attributes out of the namespaces of the semantic conventions. This record departs
from it in one value: `messaging.destination.name` is a key of the conventions, and it holds the name of a
transport, which is not what the conventions define for it (below). It is accepted because the user of the package
chose the transport name, and because this is the key that backends use to name the operation.

## Decision

The package registers a hook on `MessageBusInterface::dispatch`, before the call, unless the SDK is disabled. For an
envelope that has a `ReceivedStamp`, it adds attributes to the current span,
and only when that span is an SDK span of kind CONSUMER of the instrumentation scope
`io.opentelemetry.contrib.php.symfony_messenger`. Any other current span, and any message without a
`ReceivedStamp`, is left alone, without an error.

| Attribute | Value |
|---|---|
| `messaging.operation.type` | `process` |
| `messaging.operation.name` | `process` |
| `messaging.destination.name` | `ReceivedStamp::getTransportName()`: the name of the transport in the configuration of the application |
| `messaging.system` | by the stamp that the receiver adds: Amazon SQS `aws_sqs`, Google Pub/Sub (`petitpress/gps-messenger-bundle`) `gcp_pubsub`, Azure Service Bus (`aymdev/messenger-azure-bundle`) `servicebus`; nothing for another transport |

- **The destination is the name of the transport, as the service developer knows it.** For a developer of a
  service the transport is what is monitored, and not the queue below it, which is only a mechanism of the transport.
  For SQS, Pub/Sub and Service Bus one transport reads one queue of the broker. The value is the name that the
  application gives its transport, not the name that the broker gives its queue, so it does not meet the definition
  in the semantic conventions (an identifier of the queue within the broker). This is chosen on purpose.
- **The DSN is never read.** It is resolved from the environment at run time and can hold credentials.
- **No `messaging.message.id`.** For SQS the id that Messenger keeps is a receipt handle, and Azure keeps a lock
  token next to the id. A receipt handle or a lock token is long, unique for each delivery, and can settle or
  release the message.
- **No `error.type`**: the instrumentation records the exception.
- **No span link.** A link is not covered by rule 1 of record [0006](0006-span-ownership-and-naming.md), and the
  parent of the span already is the context of the sender (record [0019](0019-messenger-trace-context-in-headers.md)).
- **`messaging.system` is set only when it is certain.** It comes from a stamp that the receiver of the transport
  adds, found by its exact class: `AmazonSqsReceivedStamp`, `GpsReceivedStamp` and, for Azure Service Bus,
  `AzureMessageStamp`, which its receiver always adds and its sender adds only after it has encoded the message.
  `AzureBrokerPropertiesStamp` is not used: a producer sets it and the serializer sends it along, so it can be on a
  message of any transport.
- A stamp that is not `NonSendableStampInterface` (Pub/Sub, Service Bus) travels with the message. So the attribute
  is left out when the envelope has the stamps of more than one broker, and when the message comes from the failure
  transport, which may be on another broker.
- **Every received message gets them, whatever its transport.** A `sync://` transport adds a `ReceivedStamp` and
  dispatches on the bus, so a message that is handled at once has a `CONSUME` span with the name of that transport,
  as one that a worker received has. The user decided this: "every message should get a span, regardless of a
  transport". The one exception is in the limits below.
- The attributes are set after the span has started. The semantic conventions want them at the start, for samplers.
  The package samples everything.
- No switch: the attributes are part of the span of the package.

The hook is on the bus, so it needs no setting of `messenger:consume`. Both kinds of worker are covered. With
`--bus` the instrumentation starts its span on the bus that is named. Without it the worker dispatches through the
routing bus (`RoutableMessageBus`), and the span of the bus inside is suppressed by the span suppression of the
package, so the hook finds no CONSUMER span there and does nothing.

### The producer side

`DISPATCH` and `SEND` spans get nothing. A `DISPATCH` span starts before the routing has picked the senders, which
may be none, one or several, so no transport is known when it starts. A `SEND` span has the class of the sender and
not the name of its transport, and with the span suppression of the package it exists only for a message that is sent
again (a retry). A transport name for either would be a guess.

## Why

Tested with Symfony Messenger 7.4.24, `opentelemetry-auto-symfony` 1.7.1, SDK 1.19.0 and the extension 1.5.0, by the
unit tests (real stamps of the three brokers, the real instrumentation), by workers that run `messenger:consume` with
and without `--bus`, and by a project that has the package installed as a dependency.

- **A worker event cannot reach the span.** It does not exist at `WorkerMessageReceivedEvent` and has ended at
  `WorkerMessageHandledEvent`.
- **A bus middleware reaches it only for a worker with `--bus`.** Without it the worker dispatches through the routing
  bus, and the span of that bus is the one that is not suppressed.
- **The hook reaches it in both cases.** The instrumentation hooks the same method. Composer loads the files of the
  dependencies of the package before its own, so the hook of the instrumentation runs first and its span is current.
  The order matters. If it were reversed, a message would lose the attributes without a sign, and a handler that
  dispatches another received envelope could put the attributes of that one on the outer span. The guard limits the
  damage to spans of the instrumentation, and the test with the package installed as a dependency
  (`InstalledPackageTest`) keeps the order of Composer.
- The closure of the hook has no types and returns `void`, like the handlers of record
  [0011](0011-method-tracing.md), where an error in a hook is only a warning of PHP.
  It starts no span and attaches no scope, because the post hook of the instrumentation detaches the scope on the top
  of the stack.
- A backend that names operations from messaging attributes can use the operation type with the destination, which
  gives `process <transport>`. A message class does not take part, so two kinds of message on one transport are one
  operation. This was **not verified** for these spans.
- The key that the naming code of one vendor reads is the deprecated `messaging.operation`. The keys of this record
  do not change the operation name there (read in the code of that vendor and run on a test span, not tested end to
  end). A later version of that vendor may read them.

What is lost, or not done:

- **A `sync://` message from inside the handler of a consumed message has no `CONSUME` span of its own.** The span
  suppression of the package hides a CONSUMER span inside another one, so the inner message shows as a `SEND` span
  inside the outer `CONSUME` span, and the outer span keeps the transport of the worker. The work of the inner
  message stays visible there. This is accepted and not changed (decision of the user).
- **An operation per message class.** A backend that groups by destination shows one operation per transport.
- A message of another transport, such as Doctrine, AMQP or in-memory, has no `messaging.system`.
- A message that is received from a broker and sent on through a failure transport on the same broker also has no
  `messaging.system`.
- One message that is routed to two transports, Azure Service Bus and another one: the second sender serializes the
  `AzureMessageStamp` that the Azure sender added, so the copy that is received from the other transport still says
  `servicebus`. The rule of more than one broker does not catch it, as that copy carries only that stamp.

## Alternatives rejected

- **A listener of `WorkerMessageReceivedEvent`:** the span does not exist then.
- **A bus middleware:** misses workers without `--bus`.
- **The destination from the DSN:** credentials, and a value that exists only at run time.
- **The name of the queue of the broker:** the package would have to read the DSN or the client of the transport.
- **`messaging.message.id`:** a receipt handle or a lock token.
- **A link to the context of the sender:** not covered by record [0006](0006-span-ownership-and-naming.md), and the
  parent already is that context.
- **An attribute of one backend for the name of the operation:** it ties the package to that backend, and the naming
  of operations belongs to the collector.
- **A change of `opentelemetry-auto-symfony`:** it is the better place for these attributes, where they could be set
  when the span starts. The decision is to keep this in the package. Remove the hook when a version of
  `opentelemetry-auto-symfony` sets these attributes itself: the hook would overwrite them.

## Date

2026-12-04

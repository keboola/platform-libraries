# 0049. At most 1000 spans per local root span

## Context

A request with N+1 queries can make tens of thousands of spans: auto-pdo makes up to three for each parameterized
query (prepare, execute, fetchAll). The SDK has no limit on the spans of a trace. Its `BatchSpanProcessor` exports
inside the request each time its batch reaches `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` (2048, record
[0012](0012-export-at-unit-end-with-circuit-breaker.md)), and without the extension `protobuf` each exported span
costs about 0.3 to 0.45 ms of CPU on a test host (records [0023](0023-drop-successful-pdo-helper-spans.md) and
[0024](0024-protobuf-extension-recommended.md)). So one such request spends
seconds on tracing. The Datadog tracer, which the package replaces, stops at 1000 spans
(`DD_TRACE_SPANS_LIMIT`).

## Decision

- A local root span (one with no parent, or with a remote parent) and the spans under it make at most
  `KBC_OTEL_SPAN_LIMIT` spans, the root included. The default is `1000`. `0` or `off` turns the limit off. Another
  value than a whole number from 1 to 1000000 warns while `OTEL_PHP_AUTOLOAD_ENABLED` is on and gives the default.
  It is read once, when Composer loads the package (record [0028](0028-package-owns-its-otel-defaults.md)).
- A span over the limit is suppressed by the strategy `kbc_spankind` (record
  [0043](0043-root-client-spans-not-exported.md)): the SDK returns the context of its parent and makes nothing. The
  spans inside it see the same parent, so they are counted and suppressed too, and a request sends the `traceparent`
  of its nearest parent that was made.
- The root gets the number of suppressed spans as the integer attribute `keboola.spans_dropped`. It also counts a
  span inside a suppressed span of the same kind (server, producer, consumer), which the span kind rule would have
  suppressed without the limit.
- Spans that start after their root has ended, while its context is still active, stay limited. The count on the
  root does not grow after the root has ended: the SDK takes no attribute on an ended span.
- Every span counts, whatever its kind and instrumentation, the spans of the application included, and so do the
  `PDO::prepare` and `fetchAll` spans that the exporter drops later (record
  [0023](0023-drop-successful-pdo-helper-spans.md)).

## Why

- Suppression is the cheapest place: the SDK checks it before the sampler, before it makes a span id, and before
  any span processor. A span processor or a sampler of the package cannot be added: the SDK builds both from a fixed
  list of names.
- Counting at the start keeps a whole tree. A parent always starts before its children, so the spans that are kept
  never miss their parent.
- 1000 is below the batch size of 2048, so a limited request no longer exports in the middle of its work.
- The attribute has a fixed name, not the prefix `app_name` of record [0006](0006-span-ownership-and-naming.md): one
  query finds limited requests in every service. `otel` is a namespace of the semantic conventions; `keboola` is not.
- The counts are kept per root span object in a `WeakMap`, so they need no reset and go with the root.

A local benchmark: PHP 8.4, sdk 1.19.0, auto-pdo, the `otlp` exporter of the package to a receiver on the same host,
one `SERVER` span with N × (prepare, execute, fetchAll) on SQLite in memory, then the export at the end of the unit.
CPU time, median of 5 runs. "Off" is `OTEL_SDK_DISABLED=true`, the cost of the queries alone.

| Queries (spans made) | protobuf | No limit | Limit 1000 | Off |
|---|---|---|---|---|
| 17 (52) | without | 19 ms | 18 ms | 0 ms |
| 5,000 (15,001) | without | 1,796 ms | 261 ms | 78 ms |
| 15,000 (45,001) | without | 6,244 ms | 549 ms | 286 ms |
| 15,000 (45,001) | with | 1,084 ms | 434 ms | 232 ms |

- With 15,000 queries and no limit, the request exported 22 times during its work; with the limit, once at its end.
- A suppressed span still runs its hooks: about 3 to 5 µs.
- The receiver was local. A real collector adds the network time of every export inside the request; that was not
  measured.

What is lost:

- The spans over the limit, their errors included. A log line written inside one carries the id of its nearest
  parent that was made.
- Trace metrics of the operations under a limited root count fewer calls. The metrics of the root are complete.
- A command whose run is one trace (record [0044](0044-console-root-span-starts-at-application-run.md)) has one
  limit for the whole run.
- 1000 spans hold about 333 parameterized queries with auto-pdo.
- With another `OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY`, there is no limit. The package warns about that value.

## Alternatives rejected

- **Larger `OTEL_BSP_*` sizes:** move the export to the end of the request, with the same CPU time and more memory.
- **Dropping spans in the exporter:** it sees spans in the order they end, so it keeps children and drops their
  parents and the root. Every span is still made and queued.
- **Limiting only the spans of the instrumentations:** a loop of spans of the application would have no limit.

## Date

2026-12-10

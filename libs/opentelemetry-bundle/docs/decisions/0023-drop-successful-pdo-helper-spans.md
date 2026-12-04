# 0023. Successful `PDO::prepare` and `PDOStatement::fetchAll` spans are not exported

## Context

auto-pdo (record [0022](0022-auto-pdo-picked-auto-doctrine-blocked.md)) creates three spans for one parameterized
read: prepare, execute and fetch. Without the PECL `protobuf` extension, each exported span costs noticeable CPU in
the process that does the work. With the option that copies the statement to the linked spans, the execute span
carries the SQL, the time of the statement and its error.

## Decision

- Before export, the package drops the spans of the instrumentation scope `io.opentelemetry.contrib.php.pdo` named
  `PDO::prepare` or `PDOStatement::fetchAll`, **unless their status is ERROR**.
- It does so only while `OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS` is true, which is the
  default of the package (record [0028](0028-package-owns-its-otel-defaults.md)).
- On by default. `KBC_OTEL_PDO_DROP_HELPER_SPANS=false` turns it off. It takes the forms of the switches of the
  package, such as `off` and `0` (record [0028](0028-package-owns-its-otel-defaults.md)).
- The switch is read from the environment or php.ini, not from the bundle configuration: the exporter is built
  before the container. It is read at each export, and only the `otlp` span exporter drops spans: `console` and
  `otlp/stdout` export them all.
- The spans are dropped before redaction, so no time is spent on them.

This is the first case where the package removes spans of an instrumentation; the second is record
[0040](0040-messenger-worker-successful-root-client-spans-not-exported.md). It does not rename any
(record [0006](0006-span-ownership-and-naming.md)).

## Why

Local harness: auto-pdo 0.6.0, sdk 1.17.0, PHP 8.4, MySQL 8.4.

- A request with 20 parameterized reads and one write transaction had 67 database spans; with the two kinds dropped
  it would have 25 (computed from the spans per operation).
- Encoding one span for export took 430 to 460 µs with the PHP implementation of protobuf and 15 to 16 µs with the
  PECL extension, on the test host. That is about 0.85 ms less per parameterized read without the extension.
- The dropped spans add little: the same SQL and a duration of a few microseconds.

A collector cannot save this CPU time: when the data reaches it, the application has already encoded it.

The saving in a running application was not measured.

What is lost:

- The link of an execute span points to the prepare span, which is no longer exported.
- The time spent preparing a statement and fetching its rows is no longer visible. Fetching a large result can
  take long.
- A failed prepare or fetch that raises no exception (silent or warning error mode of PDO) has no ERROR status and
  is dropped.
- A log line written during such a call carries the id of a span that does not exist.
- The cost of the hooks, about 26 µs per span on the test host, is still paid.

## Alternatives rejected

- **Export everything:** pays the encoding and the ingest of spans that say nothing new.
- **A filter in the collector:** saves ingest, but not the CPU time of the application.
- **Turning auto-pdo off for these methods:** it has no such option.
- **Dropping them also without the statement on the execute span:** the SQL would be lost.

## Date

2026-11-30

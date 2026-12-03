# 0022. `opentelemetry-auto-pdo` for database spans; `opentelemetry-auto-doctrine` is blocked

## Context

Services reach their databases through Doctrine DBAL and ORM. Some code uses PDO directly, such as Symfony's
`PdoSessionHandler` or a storage driver built on raw PDO. Contrib has one instrumentation for PDO and one for
Doctrine DBAL.

## Decision

- Database spans come from `opentelemetry-auto-pdo` (`^0.6`). It was a Composer suggestion; record
  [0034](0034-package-owns-instrumentation-versions.md) replaces that, and the package requires it.
- The package declares a Composer `conflict` with `open-telemetry/opentelemetry-auto-doctrine`, in every version.
- The package turns on `OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS`, so the span of the
  execution carries the SQL; the environment can override it
  (record [0028](0028-package-owns-its-otel-defaults.md)).
- Redaction of SQL text and of database error messages is mandatory
  (record [0027](0027-redaction-rules.md)).

## Why

Local harness: auto-pdo 0.6.0, auto-doctrine 0.5.1, PHP 8.4, PECL `opentelemetry` 1.5.0, sdk 1.17.0, MySQL 8.4,
DBAL 3.10.7 with ORM 2.20.14, and DBAL 4.5.0 with ORM 3.7.7.

- **Coverage.** auto-pdo traced the statements of both DBAL and ORM versions, and raw PDO. auto-doctrine traced
  none of the raw PDO scenario (0 spans against 13).
- **Duplicates.** auto-doctrine hooks the DBAL interfaces, so each driver middleware adds a nested copy of a span:
  with the logging middleware, 21 spans instead of 7 unless the experimental `spankind` suppression is on
  ([opentelemetry-php#1931](https://github.com/open-telemetry/opentelemetry-php/issues/1931), open). auto-pdo gave
  the same spans with and without it.
- **Data.** Query spans of auto-doctrine have no `db.system.name`, and some of its span names are empty or broken.
- **Failed connects.** With `spankind`, auto-doctrine showed a connect that failed twice and then succeeded as one
  successful span. auto-pdo showed each attempt, the failed ones as ERROR.
- **Cost per parameterized read** (hooks and SDK, on the test host): auto-pdo +80 µs, auto-doctrine +54 µs, both
  together +119 µs.
- No scope or memory leak in a loop of 10 000 units in one process, with either package.
- Both packages record the full SQL text with its literal values, and MySQL error messages repeat bound values.
  Neither package removes them.

Costs:

- auto-pdo spans are named after the PHP method (such as `PDOStatement::execute`) and have no
  `db.operation.name`.
- A failed connect span has no `server.address` or database attributes.
- auto-pdo creates more spans than auto-doctrine: 67 against 47 in a request with 20 parameterized reads and one
  write transaction (computed from the spans per operation). Each exported span costs CPU, about 0.4 ms without the
  PECL `protobuf` extension on the test host.

Not tested: PostgreSQL, and a real RoadRunner or Messenger worker.

## Alternatives rejected

- **auto-doctrine only:** misses all code that uses PDO directly, and has the faults above.
- **Both:** each operation is doubled without `spankind`; with it, the result has the faults of auto-doctrine, and
  the cost per read is the highest.
- **Documentation only, without `conflict`:** the duplicate and missing spans do not raise an error.

## Date

2026-11-30

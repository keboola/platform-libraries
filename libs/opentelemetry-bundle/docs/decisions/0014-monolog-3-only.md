# 0014. Monolog 3 only

## Context

Monolog 2 and 3 have different processor and formatter interfaces. A few services still lock Monolog 2.11.

## Decision

The package requires `monolog/monolog: ^3.9` and `symfony/monolog-bundle: ^3.9 || ^4.0`. Services on Monolog 2
upgrade before they adopt it.

## Why

- One code path for the processor and the formatter, tested once.
- Only a few services use Monolog 2, and they have to upgrade anyway.
- Before Monolog 3.8.0, `JsonFormatter` formats a JSON batch without `normalizeRecord()`, the method that moves
  the trace ids to the root of the line ([record 0003](0003-replace-logging-bundle.md)).
- Monolog 3.8.0 documents the return type of `normalizeException()` as `array|string`, against its native `array`.
  PHPStan 2.1.0 then rejects the override of the formatter. 3.9.0 documents an array.
- With `symfony/monolog-bundle` 3.8.0 and the other dependencies at their lowest versions, the tests that boot the
  bundle report deprecations and fail. With 3.9.0 they pass.

Cost: the upgrade is a prerequisite of migration for those services.

## Alternatives rejected

- **`^2.9 || ^3.0`:** two implementations or a compatibility layer, and a second test matrix, for a version that
  is on its way out.
- **`^3.0` with an own `formatBatchJson()`:** before 3.8.0 such a batch still writes an empty `context` or `extra`
  as `[]`, and a single record writes `{}`.

## Date

2026-11-30

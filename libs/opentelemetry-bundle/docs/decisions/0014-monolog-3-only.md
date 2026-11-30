# 0014. Monolog 3 only

## Context

Monolog 2 and 3 have different processor and formatter interfaces. A few services still lock Monolog 2.11.

## Decision

The package requires `monolog/monolog: ^3.0`. Services on Monolog 2 upgrade before they adopt it.

## Why

- One code path for the processor and the formatter, tested once.
- Only a few services use Monolog 2, and they have to upgrade anyway.

Cost: the upgrade is a prerequisite of migration for those services.

## Alternatives rejected

- **`^2.9 || ^3.0`:** two implementations or a compatibility layer, and a second test matrix, for a version that
  is on its way out.

## Date

2026-11-30

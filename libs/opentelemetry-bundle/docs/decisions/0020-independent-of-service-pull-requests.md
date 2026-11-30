# 0020. No dependency on the per-service OpenTelemetry changes

## Context

Some services already have their own OpenTelemetry changes in progress, with code that this package would
replace.

## Decision

The plan of the package does not depend on those changes. Such a service adopts the package before its own
rollout if the package is ready, and later otherwise. A pilot service still proves the package on a development
environment.

## Why

Neither side then waits for the other: a service can ship its own code, and the package can follow its own
schedule.

Cost: a service that ships first removes its own code later.

## Alternatives rejected

- **Services wait for the package:** it delays their move to OpenTelemetry.
- **The package waits for the services to merge:** its schedule then depends on theirs.

## Date

2026-11-30

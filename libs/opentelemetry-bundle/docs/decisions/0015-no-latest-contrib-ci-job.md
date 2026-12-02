# 0015. No CI job for the latest contrib releases

## Context

Contrib instrumentations are young; a new release can change behaviour. A separate CI job could test the newest
versions.

## Decision

No separate job. The normal CI of the library is enough. Services lock their versions and upgrade on purpose.

## Why

- Libraries in the monorepo have no lock file, so every CI run installs the newest versions that the constraints
  allow. A contrib release reaches the next run of this library.
- On 2026-11-30 a normal install resolved sdk 1.18.0 and api 1.13.0, released four days earlier.

Limit: the library CI runs only when the library, or the shared CI files, change. A release shows up at the next
such change, not on the day it appears.

## Alternatives rejected

- **A second job outside the required check:** it resolves the same versions as the normal job.
- **Upper bounds on every contrib version:** each upstream release would need a change here before a service can
  use it.

## Date

2026-11-30

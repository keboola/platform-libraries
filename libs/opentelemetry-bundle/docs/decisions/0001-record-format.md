# 0001. Decision record format

## Context

The package makes choices that are not obvious from its code: which instrumentations it blocks, which spans it
creates, how it exports. People who use or change the package need the reasons where the code is.

## Decision

Each design decision is one record in `docs/decisions/NNNN-<slug>.md`, written from [`template.md`](template.md):
**Context · Decision · Why (with the evidence summary: numbers, versions, upstream links) · Alternatives
rejected · Date**.

- A record stands alone. It links only to public sources and to other records.
- The package is published from a public repository. A record holds no private information.
- Numbers are not reused. A gap in the numbering is normal.
- A changed decision gets a new record, and the old one says which record replaces it. The rule applies from the
  release 0.1.0: until then a record can be edited.

## Why

`docs/decisions/` is inside the library directory, so the monorepo split copies it to the standalone repository
with the code. Reasons kept in pull requests or private documents do not reach the people who read the package.

## Alternatives rejected

- **Code comments:** they describe one place, not a choice that spans several.
- **One long design document:** it is hard to see which parts are still valid.
- **Links to external research notes:** the reader cannot open them, and they are not versioned with the code.

## Date

2026-11-30

# 0051. A client span inside a client span is exported

## Context

The strategy `spankind` of the SDK makes no span of a kind while a span of the same kind is active, for `CLIENT`,
`SERVER`, `PRODUCER` and `CONSUMER`. Record [0028](0028-package-owns-its-otel-defaults.md) used it so that two
instrumentations of one call give one client span. The pairs that did this (auto-curl with auto-guzzle, auto-psr18
with auto-symfony) are now blocked by a Composer `conflict` (records
[0008](0008-block-auto-curl.md), [0009](0009-block-auto-psr18.md)), and auto-symfony drops the duplicates of its own
decorators. Today the rule hides only a client span that the application makes around an instrumented call, or a
decorator that makes another call inside one. Other SDKs, Go among them, export these.

## Decision

`kbc_spankind` does not suppress a `CLIENT` span inside a `CLIENT` span. It still suppresses `SERVER`, `PRODUCER` and
`CONSUMER` spans inside a span of the same kind, as the Messenger instrumentation nests `PRODUCER` spans. The rule
for a client span without a parent (record [0043](0043-root-client-spans-not-exported.md)), the excluded URLs (record
[0050](0050-excluded-urls-for-each-request.md)) and the span limit (record
[0049](0049-span-limit-per-local-root.md)) apply to every client span as before. The strategy is not set to `none`.

## Why

- The nested span is real timing data, not a duplicate: a retry, a token fetch, a call that a decorator makes.
- A span inside a span of the same kind makes no new duplicates today, so the rule costs nothing to drop.
- Tested with the real SDK: a client span inside a client span under a job is exported; a server, producer and
  consumer span inside one of the same kind is not.
- Not tested: a new pair of instrumentations that trace one call twice. It would now give two spans.
- If the package falls back to `spankind` (record 0028), nested client spans are suppressed again.

## Alternatives rejected

- **Strategy `none`:** doubles the Messenger `PRODUCER` spans and lifts the rule for `SERVER` and `CONSUMER` spans.
- **Keep the rule:** hides the calls of decorators and of client spans that the application makes.

## Date

2026-12-16

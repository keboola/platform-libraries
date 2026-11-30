# 0009. `opentelemetry-auto-psr18` is blocked

## Context

`auto-psr18` traces any PSR-18 client. The main PSR-18 user in the services is the Elasticsearch client.

## Decision

The package declares a Composer `conflict` with `open-telemetry/opentelemetry-auto-psr18`, in every version.

## Why

Local harness: auto-psr18 1.4.0, elasticsearch-php 8.19.0, elastic-transport 8.11.1, sdk 1.17.0.

- The Elasticsearch span has a relative `url.full` (such as `/idx/_doc/1`) and an empty `server.address`, because
  the hook on `sendRequest` of elastic-transport runs before that method sets the host.
- That span wins over the more useful span of the underlying HTTP client.
- `auto-symfony` already traces the Elasticsearch calls that go through the Symfony `Psr18Client`, with the full
  URL (record [0007](0007-http-client-instrumentation-set.md)).

## Alternatives rejected

- **Keep it for coverage of other PSR-18 clients:** in the application checked it added no real coverage, and the
  Elasticsearch spans get worse.
- **Documentation only, without `conflict`:** the spans look valid, so the problem is easy to miss.

## Date

2026-11-30

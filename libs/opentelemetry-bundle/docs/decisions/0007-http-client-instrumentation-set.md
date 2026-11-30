# 0007. HTTP client instrumentation: auto-symfony and auto-guzzle, with mandatory redaction

## Context

Services make outgoing HTTP calls through Guzzle, Symfony HttpClient, SDKs built on them (Elasticsearch, AWS,
Pub/Sub) and a few raw `curl` calls. Several contrib instrumentations can trace these calls.

## Decision

- Use `opentelemetry-auto-symfony` with its HttpClient part on, plus `opentelemetry-auto-guzzle`.
- Do not use `auto-curl` (record [0008](0008-block-auto-curl.md)) or `auto-psr18`
  (record [0009](0009-block-auto-psr18.md)).
- Redaction of HTTP client spans at the source, before export, is a permanent part of the package.
- `auto-symfony` is required by the package. `auto-guzzle` is a suggestion, for services that use Guzzle. When the
  container is built with `guzzlehttp/guzzle` installed and without `auto-guzzle`, the bundle logs a warning.

## Why

Local harness: PHP 8.3, PECL `opentelemetry` 1.5.0, sdk 1.17.0, auto-symfony 1.7.0, auto-guzzle 1.5.0, fake
targets.

- No context scope leaked after a timeout, a refused connection or a 503. A long-running loop stayed clean.
- Every request that reached a target was traced once, with one `traceparent`: Guzzle Pool 6 of 6, Symfony
  concurrent 5 of 5, AWS 4 of 4, Pub/Sub 2 of 2.
- Symfony HttpClient and Elasticsearch 503 responses set the span status to ERROR.
- In the tested versions, both instrumentations keep the user name and password in `url.full`, and keep paths and
  query strings, which can hold secrets. Guzzle also repeats path and query in its exception message.
  auto-symfony 1.7.1, which was not the tested version, redacts the user info of HttpClient URLs (read in its
  changelog and code). It keeps path and query. So redaction cannot be left to contrib.

Known gaps, accepted:

- Raw `curl` and other clients that use neither Guzzle nor Symfony HttpClient are not traced.
- A Symfony HttpClient call that fails before any response (refused, timeout) gets no span.
- There are no spans for Elasticsearch operations, only for its HTTP calls.

## Alternatives rejected

- **auto-curl alone, or next to auto-guzzle:** see record 0008.
- **auto-psr18 for Elasticsearch:** see record 0009.
- **auto-guzzle only:** Symfony HttpClient and the Elasticsearch client stay untraced.
- **Turning off the HttpClient part of auto-symfony:** it has no switch of its own;
  `OTEL_PHP_DISABLED_INSTRUMENTATIONS=symfony` also turns off the server and Messenger spans.
- **Redaction in the collector only:** the secret has then already left the service.

## Date

2026-11-30

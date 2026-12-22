# 0026. `opentelemetry-auto-symfony` for server, Messenger and HttpClient spans

## Context

A Symfony service needs spans for incoming requests, consumed and dispatched messages, and outgoing calls of
Symfony HttpClient.

## Decision

- The package requires `open-telemetry/opentelemetry-auto-symfony: ^1.7.1`, with all its parts on.
- The package therefore **cannot be installed without the PHP extension `opentelemetry`**. Every image that uses
  the package, its test images included, ships the extension. No `--ignore-platform-req`.
- The package adds to the contrib spans; it does not rename them
  (record [0006](0006-span-ownership-and-naming.md)), except the span of a request
  (record [0052](0052-route-path-in-request-span-names.md)).

## Why

- It is the contrib instrumentation for the Symfony HTTP kernel, Messenger and HttpClient, so the package does
  not have to write these hooks.
- Its HttpClient part traced Symfony HttpClient and Elasticsearch calls without the scope leak and the missed
  requests of auto-curl. Calls that fail before any response get no span
  (record [0007](0007-http-client-instrumentation-set.md)).
- auto-symfony 1.7.1 declares `ext-opentelemetry` as a requirement. Composer refuses to install it without the
  extension (verified on 2026-11-30). Service images that use the package run the extension anyway.

Known problems that the package has to handle:

- A context scope of an unsampled request is not detached in long-running workers:
  [opentelemetry-php#2158](https://github.com/open-telemetry/opentelemetry-php/issues/2158).
- A console instrumentation is proposed under the same on/off switch:
  [opentelemetry-php-contrib#661](https://github.com/open-telemetry/opentelemetry-php-contrib/pull/661).

## Alternatives rejected

- **Own hooks for the kernel, Messenger and HttpClient:** more code to keep up with Symfony.
- **auto-symfony as a Composer suggestion:** the package would install without the extension, but each service
  would have to require the instrumentation itself, and the bundle is built on its spans.
- **`symfony-sdk-bundle`:** record [0010](0010-no-symfony-sdk-bundle.md).

## Date

2026-11-30

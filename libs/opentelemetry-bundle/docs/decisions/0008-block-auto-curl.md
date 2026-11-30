# 0008. `opentelemetry-auto-curl` is blocked

## Context

`auto-curl` reaches every HTTP client that is built on curl, raw calls included, so it looks like the simplest
choice.

## Decision

The package declares a Composer `conflict` with `open-telemetry/opentelemetry-auto-curl`, in every version.

## Why

Local harness: auto-curl 0.4.0, PHP 8.3, PECL `opentelemetry` 1.5.0, sdk 1.17.0, auto-symfony 1.7.0.

- **Scope leak.** One Symfony HttpClient timeout leaves a context scope attached for the rest of the process. With
  the `spankind` span suppression, no later server or client span of that process was exported (20 of 20 runs), and
  all later outgoing requests carried the same dead `traceparent`. RoadRunner workers and Messenger consumers live
  for hours.
- **Missed requests.** A handle added to a running `curl_multi` gets no span and no `traceparent`. A Guzzle Pool
  with concurrency 2 traced 3 of 6 requests.
- Errors on the `curl_multi` path are often recorded as success, and 4xx and 5xx responses never set ERROR.
- Next to auto-guzzle, asynchronous calls also produce two sibling spans.

Source of the instrumentation:
[opentelemetry-php-contrib](https://github.com/open-telemetry/opentelemetry-php-contrib).

Cost: raw `curl` calls are not traced.

Revisit when the scope leak, the missed handles and the two status defects are fixed upstream.

## Alternatives rejected

- **auto-curl alone:** all defects above.
- **auto-curl next to auto-guzzle:** keeps the defects and adds duplicate spans.
- **Documentation only, without `conflict`:** the failure is silent; a service sees missing traces, not an error.

## Date

2026-11-30

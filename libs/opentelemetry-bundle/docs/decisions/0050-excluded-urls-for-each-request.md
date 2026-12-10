# 0050. Excluded URLs are matched for each request of the kernel

## Context

`OTEL_PHP_EXCLUDED_URLS` is a list of regular expressions for requests that need no spans, such as health checks and
metrics. The SDK matches it once, in `SdkAutoloader::autoload()`, against `$_SERVER['REQUEST_URI']`, and sets
nothing up when it matches. A web server that starts PHP for each request does that for each request.

A RoadRunner worker starts PHP once, before its first request. `REQUEST_URI` is not set then, nothing matches, the
SDK stays on, and every later request is traced, the excluded ones too. A test with a real worker made a `GET`
server span and its children for `/health-check`.

## Decision

- While Composer loads the package, and only with `OTEL_PHP_AUTOLOAD_ENABLED` on, it reads `OTEL_PHP_EXCLUDED_URLS`
  with the parser of the SDK. It drops an entry that is not a valid regular expression, with a warning. It drops an
  empty entry, such as the one that a trailing comma makes, with one warning too: the SDK would take it as a match for
  every URI, which is what a web server does, but nobody writes a trailing comma to turn tracing off, and a worker
  that traced before the release would export nothing after it.
- With one entry or more, it hooks `HttpKernelInterface::handle()`. For a main request, the hook matches
  `Request::getRequestUri()` against the entries, the way the SDK does: `preg_match('|<entry>|', $uri)`. The URI
  includes the query string, as `REQUEST_URI` does. The result is kept until the next main request.
- `terminate()` clears the result.
- While the result is a match, `kbc_spankind` (record
  [0043](0043-root-client-spans-not-exported.md)) suppresses every span, whatever its kind and instrumentation:
  the server span, its children and the spans of the application. The SDK makes none of them.
- When the process started for an excluded URL, as under Apache, the SDK is not set up and the package registers no
  hook. Nothing is handled twice. A command line process serves no request through a kernel and is not changed.
- With another `OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY`, a request is not excluded, and the package warns, as
  for the span limit (record [0049](0049-span-limit-per-local-root.md)).

## Why

- The suppression is the cheapest and most complete place: the SDK checks it before the sampler and before it makes a
  span id, and it sees all spans. A request with a trace context of a caller that sampled it makes none either,
  which a non-sampling parent span in the context would not give: the instrumentation replaces the parent with the
  one in the headers.
- The hook is on the interface and not on `HttpKernel`: the hook of a class runs before the hook of its interface,
  and the instrumentation registers its hook on `HttpKernel` before the package does. The application kernel
  (`Kernel::handle()`) or a decorator such as `HttpCache` is the outer call, and it comes before `HttpKernel::handle()`,
  where the instrumentation starts the server span.
- A flag, not a context, because the instrumentation does not detach the scope of a request that it does not
  record (record [0018](0018-roadrunner-unit-per-request.md)). A value in a scope would stay for the next request.
  The flag is set again for each main request and cleared at `terminate()`, so a request never sees the result of
  the one before.
- The entries are read once, as every setting of the package (record
  [0028](0028-package-owns-its-otel-defaults.md)). A service that uses the setting under Apache changes nothing.
- An invalid entry is dropped at load: in a worker it would otherwise warn on every request, and a development
  kernel turns a warning into an exception.

Tested: RoadRunner 3.2.0, one worker, PHP 8.2, extension 1.5.0, sdk 1.19.0, auto-symfony 1.7.1, with a kernel that
wraps an `HttpKernel` as the kernel of a service does.

| Case | Result |
|---|---|
| Excluded request, then a normal one | no span for the first; the second a root of a new trace, with its child |
| Normal request, then an excluded one, then a normal one | spans of the first and the third only |
| Excluded request with a `traceparent` that the caller sampled | no span; the next request does not join that trace |
| `/health-check?probe=1` against `/health-check$` | traced: the query string is part of the URI, as for the SDK |
| Apache and PHP-FPM, FrankenPHP in classic mode | as before: no SDK for an excluded URL |

What is not covered:

- A runner that calls an `HttpKernel` directly, with no kernel of the application in front of it: the server span is
  made, and the spans under it are not. The kernel of a Symfony application is `Kernel`, which calls it.
- Spans that start outside a request, such as a worker that runs a Messenger consumer.
- `AutoRootSpan` of the SDK, which the package does not support (record 0028).
- `OTEL_PHP_EXCLUDED_REQUEST_HEADERS`: the SDK checks it once, when PHP starts, and never in the command line, so a
  RoadRunner worker does not apply it. That is as before.
- A request that fails and is not terminated: the result of that request stays until the next main request, so spans
  that the runner makes between the two are suppressed after an excluded request.
- A main request that the application handles inside another request: the result of the last one counts until
  `terminate()`.
- Requests that run at the same time in one process, such as fibers: they share the result. RoadRunner serves one
  request at a time.
- A request of a caller that sampled it and is excluded: it makes no span, but the context of the caller stays
  current, so a call that the request makes carries the `traceparent` of the caller.
- A web server with a request line that has an absolute URI: the SDK matches `REQUEST_URI` with the host, and the
  package matches the value of Symfony, without it. A request can therefore be excluded by the package that the
  SDK has set up.
- The matching is the one of the SDK, so a `|` in an entry breaks the pattern: `a|b` is no alternation here either.
  Such an entry is dropped with a warning.

## Alternatives rejected

- **A non-sampling parent span in the context:** the instrumentation extracts the parent from the headers, so a caller
  that sampled the request would override it.
- **A scope with a context key:** the scope of a request that is not recorded stays attached, so the key would stay
  for the next request.
- **A hook on `HttpKernel::handle()`:** it runs after the hook of the instrumentation, so the server span exists
  already.
- **A hook on the HTTP worker of RoadRunner:** it knows the URI, but covers only RoadRunner, and not the other
  runners of a kernel.
- **Hooks that disable the SDK for the request:** the SDK builds its providers once for the process.

## Date

2026-12-10

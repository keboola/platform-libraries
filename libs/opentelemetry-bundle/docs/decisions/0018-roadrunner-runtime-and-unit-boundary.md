# 0018. RoadRunner runtime and the unit boundary

## Context

A RoadRunner worker serves many requests in one PHP process. Two things the SDK and the instrumentations do for a
process that ends with its request do not happen there:

- The package exports at the end of a unit of work (record [0012](0012-export-at-unit-end-with-circuit-breaker.md)).
  Something has to say where a unit ends.
- A scope that is not detached stays for all later requests. `opentelemetry-auto-symfony` 1.7.1 leaves the scope of
  a request that is not recorded: its hook on `HttpKernel::terminate` returns before the detach
  ([opentelemetry-php#2158](https://github.com/open-telemetry/opentelemetry-php/issues/2158)). Without an SDK, one
  scope stays per request. With a parent based sampler, one request of a caller that did not sample makes every later
  request without a caller an unrecorded child of it.

The server span of a request that the kernel answers ends in that hook, so the request is complete only after
`terminate()`.

## Decision

- `UnitBoundary` is one unit of work. `begin()` keeps the current scope. `end()` detaches every scope attached
  since, then flushes the tracer provider. It ends no span, never throws, and a second call does nothing. It is
  public, for Messenger consumers and for worker loops of a service.
- The package has the Symfony runtime and runner for RoadRunner. The runner begins a unit before it handles a
  request and ends it after `respond()` and `terminate()`, also when one of them failed.
- A service selects the runtime with `APP_RUNTIME` and deletes its own copy.

## Why

- The reset does not depend on why a scope stayed, so it stays useful when the upstream defect is fixed.
- `end()` ends no span: a span belongs to the code that started it (record
  [0006](0006-span-ownership-and-naming.md)), and nothing can be ended twice. In the tested failures the server span
  was ended by its instrumentation, or by the shutdown of the process after a fatal error (record
  [0016](0016-status-on-abnormal-end.md)).
- The runner is in the package, because the export has to run after `terminate()`, which only the runner calls.
  `runtime/roadrunner-symfony-nyholm` 1.0.0 does not support `spiral/roadrunner-http` 4.
- `APP_RUNTIME`: `symfony/runtime` reads `extra.runtime.class` from the `composer.json` of the application only, so
  a package cannot select its runtime that way.

Tests: RoadRunner 3.2.0, one worker, PHP 8.4, sdk 1.18.0, auto-symfony 1.7.1, protobuf 5.36.2, a collector on the
same host. The same tests also pass with `symfony/runtime` 6.4.3 and `spiral/roadrunner-http` 4.2.0, and with
`spiral/roadrunner-http` 4.0.0.

| Case | Result |
|---|---|
| Unsampled caller with `parentbased_always_on`, then a request without a caller | the second request is recorded, as a root of a new trace |
| Exception that the application answers, or that leaves the kernel | exported with the status ERROR before the next request; the next one starts a new trace |
| Fatal error | the worker ends, the span of the request is exported with the status ERROR, a new worker serves the next request |
| Request of 5.5 s with 600 spans | nothing exported during the request, one export after it |
| Worker replaced after `max_jobs`; `SIGTERM` of the server during a request | every request exported, the server ends with exit code 0 |

Time after the response, as the next request of the same worker sees it:

| Case | Next request |
|---|---|
| 200 requests one after the other, SDK off | median 0.2 ms, 95th percentile 0.5 ms |
| The same, SDK on, healthy collector | median 0.8 ms, 95th percentile 1.0 ms |
| After a request with 600 spans | 8 to 13 ms |
| Collector that does not answer, first request after it stopped | 203 to 207 ms; the response before it was not delayed (1 to 4 ms) |
| The 20 requests after that (the export pauses) | at most 2.3 ms |

Costs:

- A worker takes its next request only after the export. Under load the time of an export adds to the time that
  requests wait for a worker.
- A unit that is killed loses all its spans (record 0012). Not tested here: a request longer than the grace period
  of a stopped server, and RoadRunner as the first process of a container.
- A span that a unit leaves open is never exported by `end()`.
- A scope detached below the start of a unit by the code of the unit makes `end()` detach the scopes of the caller
  too.

## Alternatives rejected

- **A listener of `kernel.terminate`:** the server span ends after all listeners, so it would wait for the next
  request. No listener runs when the kernel throws.
- **A flush without the reset:** the scopes stay.
- **`end()` ends the open spans:** it would end spans of other code, with a wrong duration.
- **Each service keeps its own runtime and runner:** the same code in every service, with the reset to repeat in
  each.
- **The package selects the runtime itself:** a file of the package that Composer loads can set
  `$_SERVER['APP_RUNTIME']` when it is unset and RoadRunner marks the process with `RR_MODE=http`.
  `autoload_runtime.php` of `symfony/runtime` 6.4 and 8.2 reads the variable only after it has loaded Composer, and
  this worked with RoadRunner 3.2.0. It would also replace a runtime that an application selects in its
  `composer.json`, and the package would change the environment of the process (record
  [0028](0028-package-owns-its-otel-defaults.md) says it does not).
- **A hook of the extension on `PSR7Worker::waitRequest`** that ends one unit and begins the next works with any
  runner. In a trial with RoadRunner 3.2.0 it ran for the last request too when the server stopped a worker
  (`max_jobs`, `ttl`, `idle_ttl`, `max_worker_memory`, `exec_ttl` passed after the response, `SIGTERM` during and
  after the work that follows a response): the order to stop arrives as the answer to the next `waitRequest()`. The
  method exists in `spiral/roadrunner-http` 2.0.0 to 4.2.1; 3.6.0 added an optional argument. It would leave every
  service with its own copy of the runtime and runner.

## Date

2026-11-30

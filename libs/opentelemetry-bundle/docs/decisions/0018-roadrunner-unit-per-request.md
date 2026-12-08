# 0018. RoadRunner: each request is one unit of work, ended by a hook

## Context

A RoadRunner worker serves many requests in one PHP process. Two things the SDK and the instrumentations do for a
process that ends with its request do not happen there:

- The package exports at the end of a unit of work (record [0012](0012-export-at-unit-end-with-circuit-breaker.md)).
  Something has to say where a unit ends.
- A scope that is not detached stays for all later requests. `opentelemetry-auto-symfony` 1.7.1 leaves the scope of
  a request that is not recorded: its hook on `HttpKernel::terminate` returns before the detach
  ([opentelemetry-php#2158](https://github.com/open-telemetry/opentelemetry-php/issues/2158)). Without an SDK, one
  scope stays per request. With a parent based sampler, one request of a caller that did not sample makes every later
  request without a caller an unrecorded child of it. With the suppression strategy of the package, `spankind`, the
  context that stays holds a server span, so no later request gets a server span, also not one of a caller that did
  sample: its other spans hang under the span of the caller.

The server span of a request that the kernel answers ends in that hook, so the request is complete only after
`terminate()`. The loop that calls it belongs to the application: services have runners of their own, or take one
from a bundle.

## Decision

- `UnitBoundary` is one unit of work. `begin()` keeps the current scope. `end()` detaches every scope attached
  since, then flushes the tracer provider. It ends no span, never throws, and a second call does nothing. It is
  public, for Messenger consumers and for worker loops of a service.
- The package hooks `Spiral\RoadRunner\Http\HttpWorkerInterface::waitRequest()` with the extension. Before each wait
  it ends the unit of the previous request and begins the next one. The hook is registered while Composer loads the
  package, also with `OTEL_SDK_DISABLED=true`.
- The package has no RoadRunner runtime or runner. A service keeps its own and sets nothing.
- The console tracer starts no root span while the environment has `RR_MODE`, which RoadRunner sets for its
  workers, also with `KBC_OTEL_TRACE_CLI` on (rule 1 of record [0017](0017-console-root-spans.md)).
- The package conflicts with `spiral/roadrunner-http` 5.0 and newer. Lifting that needs a run of the tests of the
  package on the new major.

## Why

- The package configures itself (record [0028](0028-package-owns-its-otel-defaults.md)): it works with any runner
  that waits there, and a service has nothing to change.
- A runner asks for the next request after it has sent the response and terminated the kernel, so the request is
  complete. RoadRunner sends the order to stop a worker as the answer to such a wait, so the last request of a worker
  is exported too.
- `PSR7Worker` waits through the HTTP worker of RoadRunner. A runner that does not use PSR-7 calls the HTTP worker
  directly, as [`baldinof/roadrunner-bundle`](https://github.com/Baldinof/roadrunner-bundle) does. One hook on the
  HTTP worker covers both, and runs once per wait.
- Without an SDK the instrumentation still attaches its scope: in a worker without the reset, the number of attached
  scopes grew from 1 to 4 over four requests.
- A root span of a command that runs a worker would be current under every request: with `spankind` no request
  would get a server span (0 of 13 in a test), and all of them would be one trace.
- The reset does not depend on why a scope stayed, so it stays useful when the upstream defect is fixed.
- `end()` ends no span: a span belongs to the code that started it (record
  [0006](0006-span-ownership-and-naming.md)), and nothing can be ended twice. In the tested failures the server span
  was ended by its instrumentation, or by the shutdown of the process after a fatal error (record
  [0016](0016-status-on-abnormal-end.md)).

Tests: RoadRunner 3.2.0, one worker, PHP 8.4, extension 1.5.0, sdk 1.18.0, auto-symfony 1.7.1, a collector on the
same host, with `spiral/roadrunner-http` 3.6.0, 4.0.0, 4.1.0, 4.2.0 and 4.2.1, and with two runners that know nothing
about the package: one on `PSR7Worker`, one on the HTTP worker. With `runtime/roadrunner-symfony-nyholm` 1.0.0 on
3.6.0 as the runtime, the cases of the unsampled caller, the exceptions, the fatal error, the long request, the
stopped workers, the stalled collector and no SDK pass too. After a failure of `kernel.terminate` its runner answers
the next request with that error. Read in its code, not tested: it terminates the kernel only after the response was
sent, so a request whose response fails loses its server span. Composer 2.11 refuses 4.2.0 by default: advisory `PKSA-xbp4-qwr2-cbjj` matches the
`spiral/roadrunner` 3.x that it requires.

| Case | Result |
|---|---|
| Unsampled caller with `parentbased_always_on`, then a request without a caller | the second request is recorded, as a root of a new trace |
| Exception that the application answers, or that leaves the kernel | exported with the status ERROR before the next request; the next one starts a new trace |
| Fatal error | the worker ends, the span of the request is exported with the status ERROR, a new worker serves the next request |
| Request of more than 5 s with 600 spans | nothing exported during the request, one export after it |
| Worker stopped by `max_jobs`, `ttl`, `idle_ttl`, `max_worker_memory` or `exec_ttl` (passed after the response), or by `SIGTERM` during or after the work that follows a response | the last request is exported before the worker process ends, in all seven cases |
| A runner that calls `forceFlush()` itself | one export per request |
| A worker that runs as a console command with the console tracer, 13 requests | 13 server spans, none of the command |
| RoadRunner as the first process of a container, `docker stop` during the work after a response, or while idle | the last request exported before the worker ended, exit code 0 |
| The same with work that outlasts the grace period | exit code 137; that request is lost, the earlier ones are exported |
| `OTEL_SDK_DISABLED=true`, or the SDK not turned on | one scope per request, none left over; nothing exported |

Time after the response, as the next request of the same worker sees it (protobuf 5.36.2, `PSR7Worker`):

| Case | Next request |
|---|---|
| 200 requests one after the other, SDK off | median 0.2 ms, 95th percentile 0.3 ms |
| The same, SDK on, healthy collector | median 0.8 ms, 95th percentile 1.0 ms |
| After a request with 600 spans | 11 to 14 ms |
| Collector that does not answer, first request after it stopped (since record 0047, the first two) | 206 ms; the response before it was not delayed (2 to 3 ms) |
| The 20 requests after that (the export pauses) | at most 1.9 ms |

Costs:

- It depends on one method of `spiral/roadrunner-http`, and on the extension. If the method stops being called,
  nothing fails in a service: a worker exports only after 2048 spans and when it ends, and scopes stay. The tests of
  the package fail on such a version only when they run on it, so a new major is blocked until they have: a service
  cannot install it together with the package.
- A class that implements only `PSR7WorkerInterface` and does not use the HTTP worker of RoadRunner is not covered,
  and neither are the workers of other RoadRunner plugins.
- A runner has to terminate the kernel before it asks for the next request. A span that is still open then is never
  exported.
- A worker takes its next request only after the export. Under load the time of an export adds to the time that
  requests wait for a worker.
- With `max_jobs`, RoadRunner answers the last job of a worker only after the worker has ended, so the work after
  that response, the export included, is part of its response time. That happens without the SDK too: 2 s of work
  after the response gave a response of 2.0 s. A collector that does not answer added about 0.2 s.
- A request with more than 2048 spans exports during the request too (record 0012).
- A unit that is killed loses all its spans (record 0012).
- A scope detached below the start of a unit by the code of the unit, for example by nested units ended out of order,
  makes `end()` detach the scopes of the caller too. It logs a warning when the scope on which it began is gone.
- A command that a worker starts as a new process inherits `RR_MODE` and gets no console root span. RoadRunner 3.2.0
  itself sets the variable for its workers only: a command of its `service` plugin and of `server.on_init` got none,
  so they keep their root span.

## Alternatives rejected

- **A runtime and a runner in the package, selected with `APP_RUNTIME`**: every service
  has to set the variable and delete its own copy, and a service with another runner is not covered.
- **The package selects such a runtime itself:** a file that Composer loads can set `$_SERVER['APP_RUNTIME']` in a
  worker that RoadRunner marks with `RR_MODE=http`, because `autoload_runtime.php` of `symfony/runtime` 6.4 and 8.2
  reads it only after it has loaded Composer. It would replace a runtime that an application selects in its
  `composer.json`, change the environment of the process, and still cover only that runner.
- **`extra.runtime.class` in the package:** `symfony/runtime` reads it from the `composer.json` of the application
  only.
- **A hook on `PSR7Worker` or `PSR7WorkerInterface`:** misses runners that call the HTTP worker directly.
- **A listener of `kernel.terminate`:** the server span ends after all listeners, so it would wait for the next
  request. No listener runs when the kernel throws.
- **A flush without the reset:** the scopes stay.
- **`end()` ends the open spans:** it would end spans of other code, with a wrong duration.

## Date

2026-12-01

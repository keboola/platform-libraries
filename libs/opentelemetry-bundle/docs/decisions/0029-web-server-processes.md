# 0029. Apache, PHP-FPM and FrankenPHP export at the end of the request, with nothing added

## Context

Under mod_php, PHP-FPM and FrankenPHP in classic mode a unit of work is a request. PHP forgets everything between
two requests, and the SDK exports from a shutdown function, which runs at the end of each. The export takes place in
the process, or the thread of FrankenPHP, that served the request.

## Decision

- The package adds no flush for these servers. The export of the SDK at the end of the request is the end of the
  unit of work.
- The package does not change the response and does not end it, so that the client would not wait.
- The pause of the export after a failure (record [0012](0012-export-at-unit-end-with-circuit-breaker.md)) is
  shared between processes and threads through APCu. Without APCu each request tries on its own.
- The worker mode of FrankenPHP is not supported yet. A worker script serves many requests in one run of PHP, so it
  needs a reset and an export after each request, as RoadRunner has
  (record [0018](0018-roadrunner-unit-per-request.md)).

A service that installs the package has to set nothing for the export. What belongs to its image and deployment:

| What | Without it |
|---|---|
| The PHP extension `apcu` | each request waits for a collector that does not answer, up to the timeout |
| `OTEL_PHP_EXCLUDED_URLS` for health checks | each check makes a trace |
| PHP-FPM: `clear_env = no` | PHP does not see the `OTEL_*` variables, and nothing is traced |
| PHP-FPM: `process_control_timeout` above the time of a request | a graceful stop loses the requests in progress |
| FrankenPHP: the extensions built for its thread-safe (ZTS) PHP | the package cannot be installed |

## Why

Tested with Apache 2.4.71 in front of mod_php and of PHP-FPM, and with FrankenPHP 1.14.0 in classic mode, PHP 8.4,
sdk 1.18.0 and 1.17.0 (FrankenPHP: 1.18.0), auto-symfony 1.7.1, APCu 5.1.28, with a Symfony HttpKernel application
without FrameworkBundle. The extensions `opentelemetry` 1.5.0, `apcu` 5.1.28 and `protobuf` 5.36.2 built for the
thread-safe PHP of FrankenPHP. CI runs the tests of the web servers on PHP 8.4; they also passed on PHP 8.2 (local
run, 2026-12-01). What follows holds for all three servers where none is named.

- A request with 600 spans over more time, by the span clock, than the default delay of the SDK made no export
  during its work and one export at its end.
- After a fatal error the spans of the request were exported with ERROR, and the next request was traced normally.
- A leaked scope did not reach the next request of the same process, or of the same thread. Nothing has to reset it.
- For an excluded URL the SDK built no tracer provider, nothing was exported and nothing was logged. The package
  still registers its settings when Composer loads it.
- A collector that accepts connections and never answers, or answers after 2 s:
  - with APCu, the first request waited for the 200 ms timeout (since record 0047, the first two). Five
    more requests, each in another process, did not try. After 30 s one request tried again. In FrankenPHP, eight
    requests at the same time, in more than one thread, did not try, and of eight such requests after 30 s one tried;
  - without APCu, every request waited.
- Whether the client waits for the export, with a stalled collector and a timeout of 1.5 s:

| Server and response | The client waits |
|---|---|
| mod_php, a Symfony response | yes |
| mod_php, a Symfony response with `Content-Length`, not compressed | no |
| mod_php, the same compressed by `mod_deflate` | yes |
| mod_php, a script that only prints its response | yes |
| PHP-FPM, a Symfony response: `Response::send()` calls `fastcgi_finish_request()` | no |
| PHP-FPM, a script that only prints its response | yes |
| FrankenPHP, a Symfony response, with or without `Content-Length`, compressed by `encode` or not: `Response::send()` calls `fastcgi_finish_request()`, which FrankenPHP provides | no |
| FrankenPHP, a script that only prints its response, compressed by `encode` or not | yes |

  With a client that waits, a request took 1.56–1.60 s; with one that does not, 64–95 ms (local run, 2026-12-01). To
  compress the short responses of the test, `encode` ran with a `minimum_length` of 1.

  In the official FrankenPHP image with its unchanged Caddyfile (`php_server`, `encode zstd br gzip`), on PHP 8.4 and
  8.2, with a collector that answered after 1 s and a timeout of 1.5 s (local runs, 2026-12-01):

  - a Symfony response was complete in under 0.1 s, before the export ended, also when compressed with zstd;
  - a script that only prints its response, shorter than the `minimum_length` of 512 bytes, took 1.0–1.1 s: the client
    waited for the export.

  In each case the process, or the thread, was busy until the export ended. With one PHP process, or one thread of
  FrankenPHP, the next request on the same connection waited for it. The official Apache images enable `mod_deflate`;
  their configuration compresses HTML and plain text, among others, but not JSON.
- Stopping the server during a request:
  - a graceful stop, `SIGWINCH` for Apache, finished the request and exported it;
  - for PHP-FPM, `SIGQUIT` did so only with `process_control_timeout` set. Its default, also in the official image,
    is 0, and the request was lost;
  - `SIGTERM` lost the request under mod_php and under PHP-FPM;
  - FrankenPHP finished and exported the request after `SIGTERM` and `SIGINT`, and lost it after `SIGQUIT`.

  The official images of Apache and PHP-FPM name `SIGWINCH` and `SIGQUIT` as their stop signals and keep the
  environment of PHP-FPM. The official FrankenPHP image names no stop signal, so a container gets `SIGTERM`.

In FrankenPHP:

- Of 100 requests, 20 at a time in 8 threads, each exported its own two spans in the trace of its caller, with the
  span inside the request as the child of the request, also for a `#[WithSpan]` method. A run of 3000 requests, 50 at
  a time in 16 threads, ended with 3000 responses and 6000 spans (local run, 2026-12-01, PHP 8.4; CI does not run it).
- With `register_argc_argv` on, `$_SERVER['argv']` of a request holds its query string, which the SDK would report as
  `process.command`. The rule of record [0027](0027-redaction-rules.md) removes it, as under mod_php.
- The tests of the library that need no server passed once on the thread-safe command line PHP of the FrankenPHP image
  (local run, 2026-12-01, PHP 8.4). CI does not run them there.

Not tested: the worker mode of FrankenPHP, FrankenPHP with TLS, HTTP/2 or HTTP/3, a `grace_period` of Caddy that ends
before the request, an application with FrameworkBundle, many concurrent requests under Apache, a process that the
system kills for its memory.

## Alternatives rejected

- **A flush on `kernel.terminate`:** auto-symfony ends the span of the request after the listeners of that event,
  so there would be two exports, and the client would wait as before.
- **Calling `fastcgi_finish_request()` from the package:** shutdown functions that run later could write nothing
  more, such as an error page.
- **Adding `Content-Length` to responses:** it changes the responses of the service, and compression removes it.
- **Sharing the pause through a file without APCu:** file access in each request, for what an extension does.

## Date

2026-11-30

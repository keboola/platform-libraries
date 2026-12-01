# 0029. Apache and PHP-FPM export at the end of the request, with nothing added

## Context

Under mod_php and PHP-FPM a unit of work is a request. PHP forgets everything between two requests, and the SDK
exports from a shutdown function, which runs at the end of each. The export takes place in the process that served
the request.

## Decision

- The package adds no flush for these servers. The export of the SDK at the end of the request is the end of the
  unit of work.
- The package does not change the response and does not end it, so that the client would not wait.
- The pause of the export after a failure (record [0012](0012-export-at-unit-end-with-circuit-breaker.md)) is
  shared between processes through APCu. Without APCu each request tries on its own.

A service that installs the package has to set nothing for the export. What belongs to its image and deployment:

| What | Without it |
|---|---|
| The PHP extension `apcu` | each request waits for a collector that does not answer, up to the timeout |
| `OTEL_PHP_EXCLUDED_URLS` for health checks | each check makes a trace |
| PHP-FPM: `clear_env = no` | PHP does not see the `OTEL_*` variables, and nothing is traced |
| PHP-FPM: `process_control_timeout` above the time of a request | a graceful stop loses the requests in progress |

## Why

Tested with Apache 2.4.71 in front of mod_php and of PHP-FPM, PHP 8.4, sdk 1.18.0 and 1.17.0, auto-symfony 1.7.1,
APCu 5.1.28, with a Symfony HttpKernel application without FrameworkBundle.

- A request with 600 spans over more time, by the span clock, than the default delay of the SDK made no export
  during its work and one export at its end.
- After a fatal error the spans of the request were exported with ERROR, and the next request was traced normally.
- A leaked scope did not reach the next request of the same process. Nothing has to reset it.
- For an excluded URL the SDK built no tracer provider, nothing was exported and nothing was logged. The package
  still registers its settings when Composer loads it.
- A collector that accepts connections and never answers, or answers after 2 s:
  - with APCu, the first request waited for the 200 ms timeout. Five more requests, each in another process, did
    not try. After 30 s one request tried again;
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

  In each case the process was busy until the export ended. With one PHP process, the next request on the same
  connection waited for it. The official Apache images enable `mod_deflate`; their configuration compresses HTML and
  plain text, among others, but not JSON.
- Stopping the server during a request:
  - a graceful stop, `SIGWINCH` for Apache, finished the request and exported it;
  - for PHP-FPM, `SIGQUIT` did so only with `process_control_timeout` set. Its default, also in the official image,
    is 0, and the request was lost;
  - `SIGTERM` lost the request in both.

  The official images name `SIGWINCH` and `SIGQUIT` as their stop signals and keep the environment of PHP-FPM.

Not tested: FrankenPHP, an application with FrameworkBundle, many concurrent requests, a process that the system
kills for its memory.

## Alternatives rejected

- **A flush on `kernel.terminate`:** auto-symfony ends the span of the request after the listeners of that event,
  so there would be two exports, and the client would wait as before.
- **Calling `fastcgi_finish_request()` from the package:** shutdown functions that run later could write nothing
  more, such as an error page.
- **Adding `Content-Length` to responses:** it changes the responses of the service, and compression removes it.
- **Sharing the pause through a file without APCu:** file access in each request, for what an extension does.

## Date

2026-11-30

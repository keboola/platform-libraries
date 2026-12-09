# 0047. Pause after two failed exports in a row, and 3 s for an export of the command line

## Context

Record [0012](0012-export-at-unit-end-with-circuit-breaker.md) gave every export 200 ms and paused the export for 30 s
after one failure. An export at the end of a unit is one large request, and a healthy collector can need longer for it
under load. One slow answer then cost all spans of 30 s. One text that is not UTF-8 did the same: protobuf refuses the
whole batch.

## Decision

- **Time limit**, while the environment sets none: 3 s in the command line, 200 ms in web servers and RoadRunner
  workers. A web service that wants more sets `OTEL_EXPORTER_OTLP_TIMEOUT`.
- **Pause** after two failures in a row, whatever the reason. A success ends the row, and so does a failure older
  than two pauses: the failed try at the end of a pause is still in the row. A failed try after a pause
  starts the next one at once. With APCu, the processes share the row as they share the pause.
- The breaker is inside the span filters. A batch that they do not send is no success.
- Span names, event names and status texts that are not UTF-8 are repaired while they are redacted.

## Why

Nobody waits for the response of a command or a Messenger worker, so a longer limit costs little there. What a collector
costs that accepts connections and does not answer:

| Run mode | At the start of the outage | Then |
|---|---|---|
| Command | 3 s at its end | the same for each command |
| Messenger worker | 2 × 3 s | 3 s in each 30 s |
| RoadRunner worker | 2 × 200 ms | 200 ms in each 30 s |
| Web server with APCu | 200 ms for two requests, and for those that export at the same time | 200 ms for one request in each 30 s |
| Web server without APCu | 200 ms for each request | the same |

Two exports that fail at the same time count as two failures. A command that someone waits for sets
`OTEL_EXPORTER_OTLP_TIMEOUT` too: a daemon that answers clients from a loop of its own, the command of a Kubernetes exec
probe, whose timeout is 1 s by default, or a command that a request starts and waits for.

Not tested: a real collector under load.

## Alternatives rejected

All but the last were built and tested, and cost much more code than they gave.

- **A limit for each request**, with hooks that see when the client has its response: 1 s for PHP-FPM, FrankenPHP and
  RoadRunner.
- **A pause at once for a collector that is not there:** a second refused connection costs 10 to 20 ms.
- **`CURLOPT_QUICK_EXIT`**, so that a name server that does not answer holds an export for the limit and not for 10 s:
  it needs an HTTP client of the package, and PHP 8.3.
- **One log line for each failed export** instead of about 27: it needs a transport and an exporter of its own.
- **UTF-8 repair of attribute keys, scopes and the resource, and with redaction off:** no known source of such text.
- **No pause:** a collector that does not answer would cost each unit of work the limit.

## Date

2026-12-08

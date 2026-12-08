# 0012. Export at unit end, with a 200 ms timeout and a circuit breaker, as package defaults

Record [0047](0047-pause-after-two-failed-exports.md) changes the time limit of the command line and
the failures that start a pause.

## Context

The PHP SDK exports in the process that does the work. With the default batch settings, a request, message or
command that runs longer than 5 s, or ends 512 spans, exports during its work. A collector that accepts
connections and does not answer then blocks the work.

## Decision

- Export only at the end of each unit of work: `OTEL_BSP_SCHEDULE_DELAY=600000`,
  `OTEL_BSP_MAX_EXPORT_BATCH_SIZE=2048`, `OTEL_BSP_MAX_QUEUE_SIZE=2048`, plus a flush per unit.
- An OTLP transport with no retries and a 200 ms timeout when the environment sets none. The environment wins.
- A circuit breaker pauses export for 30 s after a failure, then lets one export try. `KBC_OTEL_EXPORT_BREAKER`
  (`on` by default; `off` removes the breaker and keeps the 200 ms transport with no retries) and
  `KBC_OTEL_EXPORT_BREAKER_PAUSE` (seconds, a whole number from 1 to 86400, 30 by default) change it. An invalid
  pause warns and gives the default. Both are read once, when Composer loads the package: a `.env` file or
  `putenv()` that comes later does not count (record [0028](0028-package-owns-its-otel-defaults.md)).
- These are defaults of the package. The environment overrides them
  (record [0028](0028-package-owns-its-otel-defaults.md)).

## Why

Only services that install the package get this behaviour, and the pilot service is the first of them. The package
is the one place to change it later.

Local tests: sdk 1.17.0, RoadRunner, one 60 s request with 1000 spans.

| Setup | Exports inside the request | Blocked, collector healthy | Blocked, collector stalled |
|---|---|---|---|
| Default batch, 200 ms transport | 11 | 162 ms | 2353 ms |
| Default batch, breaker, 200 ms | 2 (stalled) | not measured | 439 ms |
| Export at unit end | 0 | 0 ms | 0 ms (one 200 ms wait after the response) |

- A 20 s stall inside the request cost 268 ms with the breaker at 200 ms and 1096 ms with the breaker at 1 s.
- With a percentage tail-sampling rule and a 10 s decision wait, a late error did not raise the keep rate in a
  replay: 4 of 40 traces with the error were kept, the same rate as traces without one. End to end, default batches
  kept 1 of 3 failing 60 s requests (a small sample), and export at unit end kept 3 of 3.
- The breaker of the package was run in forked processes that share APCu, as the children of a web server do: after
  one failed export (215 ms), four others skipped the export in 5 to 7 ms; after 30 s one of them tried again and
  the rest still skipped it. Without APCu, each process waited once.
- The flush per unit kept all finished units in every crash test.
- Not tested: export at unit end together with the breaker. The runs with export at the end used a transport with a
  200 ms timeout and no breaker.

Costs:

- A unit that is killed loses all its spans: 400 of 400 in the SIGKILL test, against about 250 already sent with
  default batches. An out of memory kill, an execution time limit of the worker and an expired shutdown grace
  period are expected to do the same; this was not tested with export at the end.
- A unit with more than 2048 spans still exports during its work.
- A short outage becomes a gap of at least 30 s.
- One large export at the end can take longer than 200 ms under load. Not measured; the pilot must measure it,
  and also memory use.

## Why the breaker can be set

- Whether a skipped export is worth a gap in the traces depends on the collector of the deployment, so a deployment
  can change the pause or turn the breaker off as a way out, without a change of the package.
- The settings are read when Composer loads the package. That is the one place that every run mode shares, a plain
  script too, so they need no container and no framework.
- The upper bound of the pause keeps the arithmetic of the breaker in range: a pause in nanoseconds by mistake would
  otherwise stop tracing.
- Off keeps the bounded transport: a collector that does not answer then costs each unit of work one 200 ms wait
  instead of one wait in each pause. A transport with no limit would be worse than no breaker.

## Alternatives rejected

- **Default batches with a short timeout:** blocks inside long units and loses late errors.
- **Default batches with the breaker:** less blocking, same loss of late errors.
- **A 1 s timeout:** about four times the blocked time in the stall test.
- **Settings per deployment until the pilot has proven them:** every deployment would carry them, and a change
  would mean a change of each (record [0028](0028-package-owns-its-otel-defaults.md)).

## Date

2026-11-30

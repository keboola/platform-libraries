# Keboola OpenTelemetry Bundle

One shared OpenTelemetry package for the PHP services of Keboola: web requests under Apache with mod_php, PHP-FPM,
FrankenPHP (classic mode) and RoadRunner, Symfony Messenger consumers, console commands and command line scripts. See
[Run modes](#run-modes).

## Status

**0.x, in development. Do not use it in a service yet.**

- Built: the SDK layer, which sets up the SDK when Composer loads the package. See [What it does](#what-it-does).
- Built: one export per request under [Apache with mod_php](#apache-with-mod_php), [PHP-FPM](#php-fpm),
  [FrankenPHP](#frankenphp) in classic mode and [RoadRunner](#roadrunner).
- Built: the export after each [Symfony Messenger](#symfony-messenger) message, the link from the sender of a message
  to its consumer, and the [unit of work](#units-of-work) for your own worker loop.
- Built: a root span for [console commands](#console-commands), and one with signal handling for
  [command line scripts](#command-line-scripts).
- Built in the Symfony bundle: the trace ids in logs, the services and naming helpers.
- Built: [spans for your methods](#method-tracing), with `Spans::traceMethod()` and `#[WithSpan]`.
- Built: a [test case](#check-your-service-for-leaked-secrets) that proves which secrets a service exports.
- Not supported yet: the worker mode of FrankenPHP.

## Design decisions

Every design decision, with its reasons, is a record in [`docs/decisions/`](docs/decisions/).

## Requirements

- PHP 8.2 or newer
- Symfony 6.4.3 or newer 6.4, 7.4 or 8
- Monolog 3.9 or newer
- The PHP extension `opentelemetry`. The package cannot be installed without it
  ([record 0026](docs/decisions/0026-auto-symfony-picked.md)).
- A PSR-18 HTTP client that the SDK can configure, such as Guzzle or Symfony HttpClient. With another one, the
  export timeout is not applied.
- Recommended PHP extensions: `protobuf` (makes the export much cheaper, see
  [record 0024](docs/decisions/0024-protobuf-extension-recommended.md)), `apcu` (web servers except RoadRunner: shares
  the pause of the export between requests), `pcntl` (commands: without it, a signal ends the process and its spans are
  lost).

## Service setup

1. Optional: say in the root `composer.json` what to do with the two Composer plugins that the packages bring:

    ```json
    {
        "config": {
            "allow-plugins": {
                "php-http/discovery": false,
                "tbachert/spi": true
            }
        }
    }
    ```

    The package works whether `tbachert/spi` is allowed or not: it registers what it needs from the SDK itself
    (tested with Composer 2.11, also without any entry for the plugin). An entry stops Composer from asking about it.

2. Require the package and the instrumentations that the service needs:

    ```bash
    composer require keboola/opentelemetry-bundle
    composer require open-telemetry/opentelemetry-auto-guzzle:^1.5  # a service that uses Guzzle
    composer require open-telemetry/opentelemetry-auto-pdo:^0.6     # a service with a database
    ```

3. Register the bundle in `config/bundles.php`:

    ```php
    Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle::class => ['all' => true],
    ```

    There is nothing to set if your app defines the container parameter `app_name`, the prefix of your
    [custom attributes](#names):

    ```yaml
    parameters:
        app_name: my-app
    ```

    Without that parameter, set `app_name` in the [configuration](#configuration) of the bundle.

4. In the deployment, tell the SDK to run, where to send the data and who the service is:

    ```
    OTEL_PHP_AUTOLOAD_ENABLED=true
    OTEL_EXPORTER_OTLP_ENDPOINT=http://collector.example:4318
    OTEL_SERVICE_NAME=my-app
    ```

    The package cannot have a default for these. It needs no other `OTEL_*` setting. For a consumer or another
    daemon that is not a Messenger consumer, also set `KBC_OTEL_TRACE_CLI=false`
    ([console commands](#console-commands)).

## What it does

When Composer loads the package, it hooks the [RoadRunner worker](#roadrunner) to make each request one unit of
work. This one happens also with `OTEL_SDK_DISABLED=true`.

Unless `OTEL_SDK_DISABLED=true`, it also:

- registers the span suppression strategies of the SDK, if the `tbachert/spi` plugin did not;
- replaces the `otlp` span exporter of the SDK with one that redacts secrets (unless `KBC_OTEL_REDACTION=off`),
  makes one attempt of at most 200 ms, and pauses for 30 s after a failed export;
- makes the `console` and `otlp/stdout` span exporters redact secrets too;
- ends the spans that are still open when the process ends, with the status ERROR after a fatal error;
- uses the wall clock for span times in command line processes;
- sets handlers of its own for `#[WithSpan]` and, with tracing on, turns it on ([method tracing](#method-tracing));
- changes the defaults below.

### Defaults

The environment and php.ini override each of them. **Leave them unset**, in deployment templates too: a value set
there hides the default of the package ([record 0028](docs/decisions/0028-package-owns-its-otel-defaults.md)).

**The settings of the exporters are read once, when Composer loads the package:** `KBC_OTEL_REDACTION`,
`KBC_OTEL_EXPORT_BREAKER` and `KBC_OTEL_EXPORT_BREAKER_PAUSE`. A `.env` file that your application loads later, and
`putenv()` after that, do not count. Set them in the environment of the process or in php.ini.

| Setting | Default of the package |
|---|---|
| `OTEL_PROPAGATORS` | `tracecontext` |
| `OTEL_TRACES_SAMPLER` | `always_on` |
| `OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY` | `spankind` |
| `OTEL_BSP_SCHEDULE_DELAY` | `600000` |
| `OTEL_BSP_MAX_QUEUE_SIZE` | `2048` |
| `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` | `2048` |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | `200` (milliseconds, traces) |
| `OTEL_METRICS_EXPORTER` | `none` |
| `OTEL_LOGS_EXPORTER` | `none` |
| `OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS` | `true` |
| `KBC_OTEL_PDO_DROP_HELPER_SPANS` | `true` |
| `KBC_OTEL_TRACE_CLI` | unset: every command gets a root span, except those of `console.untraced_commands` |
| `KBC_OTEL_REDACTION` | `on` |
| `KBC_OTEL_EXPORT_BREAKER` | `on` |
| `KBC_OTEL_EXPORT_BREAKER_PAUSE` | `30` (seconds) |

- `KBC_OTEL_PDO_DROP_HELPER_SPANS` drops the successful `PDO::prepare` and `PDOStatement::fetchAll` spans before
  export ([record 0023](docs/decisions/0023-drop-successful-pdo-helper-spans.md)).
- `KBC_OTEL_TRACE_CLI` decides which console commands get a root span. Unset, the list `console.untraced_commands`
  decides; `on` traces every command and `off` none ([console commands](#console-commands)).
- `KBC_OTEL_REDACTION=off` exports spans **without redaction**. It is for local debugging only, never for a
  deployment ([redaction](#redaction)).
- `KBC_OTEL_EXPORT_BREAKER` turns the circuit breaker of the export on or off, and `KBC_OTEL_EXPORT_BREAKER_PAUSE` is
  the pause after a failed export, in seconds ([export breaker](#export-breaker)).

### Export breaker

After an export fails, the package skips every export for a pause of **30 seconds** and then lets one export try
again ([record 0012](docs/decisions/0012-export-at-unit-end-with-circuit-breaker.md)). The spans of the skipped
exports are dropped. Where APCu is on, the processes of a web server share the pause. Without it, each process keeps
its own.

- `KBC_OTEL_EXPORT_BREAKER=off` removes the breaker. Every export then tries the collector, and a collector that does
  not answer costs each unit of work one wait. The transport stays bounded either way: 200 ms, no retries.
- `KBC_OTEL_EXPORT_BREAKER_PAUSE` is the pause in seconds, a whole number from 1 to 86400. Another value logs a
  warning, and the pause is 30 seconds.

Both are read once, when Composer loads the package, so they work in every run mode, a plain script too. The switch
takes the values below.

The `KBC_OTEL_*` switches accept `true`/`false`, `on`/`off`, `1`/`0` and `yes`/`no`, in any case. Another value
logs a warning, and the default is used. The `OTEL_*` settings accept only what the SDK accepts.

**Not supported:** the transaction span of the SDK (`OTEL_PHP_TRANSACTION_SPAN_ENABLED`,
`OTEL_PHP_TRANSACTION_SPAN_ENABLED_CLI` and the deprecated `OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN`) and
`OTEL_CONFIG_FILE`. With them, spans can be exported **without redaction**. The package logs a warning.

### Redaction

[Record 0027](docs/decisions/0027-redaction-rules.md) has the rules. In short: URLs are reduced to their scheme,
host and port (the URL of a received request keeps its path), SQL literals and the values that databases repeat in
errors are removed, spans of outgoing HTTP calls keep no exception messages, and secret headers, secret query values
and Keboola tokens are replaced. Tokens and URLs in the trace state that a caller sends are redacted in the export.

**`KBC_OTEL_REDACTION=off` is for local debugging only, never for a deployment.** It removes redaction from the
`otlp`, `console` and `otlp/stdout` span exporters, resource and trace state included, and changes nothing else.
Secrets in URLs, SQL, headers and error messages are then exported. The package logs a warning when it builds the
exporter: once for each process, or once for each request under a web server. It is a log of OpenTelemetry, so
`OTEL_LOG_LEVEL=error` and `OTEL_PHP_LOG_DESTINATION=none` hide it.

The switch is read once, when Composer loads the package, so it works in every run mode. A `.env` line cannot turn
redaction off, and an invalid value warns and leaves it on. The
[canary tests](#check-your-service-for-leaked-secrets) start their processes with it on, whatever the environment
says, and fail when a log holds the warning.

**What your code puts into a span, and the headers that you tell an instrumentation to record, are your
responsibility.**

**Not covered**, among others:

- secrets in exception text that are not URLs or tokens, such as the response body excerpt of a Guzzle exception on
  the server or consumer span that the exception reaches;
- secrets that are not URLs or tokens in span names, span attributes of your code, the values of other recorded
  headers, the `User-Agent` header and the trace state;
- mail addresses in errors of mailers;
- database errors other than those listed in the record, and statements that are not SQL;
- logs, metrics, and span exporters other than `otlp`, `console` and `otlp/stdout`.

[Check your service](#check-your-service-for-leaked-secrets) with secrets of its own.

## Run modes

A unit of work is a request, a message or a process. The package exports at its end, with the same exporter, redaction
and logs in every mode ([record 0002](docs/decisions/0002-one-package-for-every-run-mode.md),
[record 0012](docs/decisions/0012-export-at-unit-end-with-circuit-breaker.md)). Every mode starts with the
[service setup](#service-setup); a command line script needs no step 3 of it.

| Mode | Unit of work | What the service adds |
|---|---|---|
| [Apache with mod_php](#apache-with-mod_php) | request | `apcu`, excluded URLs |
| [PHP-FPM](#php-fpm) | request | `apcu`, excluded URLs, `process_control_timeout` |
| [FrankenPHP](#frankenphp), classic mode | request | `apcu`, excluded URLs |
| [RoadRunner](#roadrunner) | request | nothing |
| [Symfony Messenger](#symfony-messenger) consumer | message | nothing |
| [Console commands](#console-commands), such as cron jobs | command | `SIGTERM` as stop signal |
| [Command line scripts](#command-line-scripts) | process | two calls in the script, `SIGTERM` as stop signal |
| A worker loop of your own, or another daemon | what you mark | [units of work](#units-of-work), `KBC_OTEL_TRACE_CLI=false` where it is a console command |

### Apache with mod_php

**You set up** the [service setup](#service-setup), and in the image and the deployment:

- Install the PHP extension `apcu`. With it, a collector that does not answer delays one request in 30 s by 200 ms.
  Without it, it delays every request.
- Set `OTEL_PHP_EXCLUDED_URLS` for the URLs of health checks. For them the SDK is not set up.

**You get** one export for each request, at its end, in the process that served it
([record 0029](docs/decisions/0029-web-server-processes.md)). Only a request with more than 2048 spans also exports
during its work. A request that ends with a fatal error is exported with the status ERROR.

The export runs after the application is done, and the client usually waits for it, which takes milliseconds while the
collector answers. A Symfony response with a `Content-Length` header that `mod_deflate` does not compress reaches the
client before the export. The process takes its next request only after the export.

A graceful stop (`SIGWINCH`, the stop signal of the official image) finishes the requests in progress and exports
them. `SIGTERM` loses them.

### PHP-FPM

**You set up** the [service setup](#service-setup), and in the image and the deployment:

- Install the PHP extension `apcu`, as under [mod_php](#apache-with-mod_php).
- Set `OTEL_PHP_EXCLUDED_URLS` for the URLs of health checks.
- Keep `clear_env = no`, as in the official image, or PHP does not see the `OTEL_*` variables.
- Set `process_control_timeout`, which is 0 by default, or a graceful stop loses the requests in progress.

**You get** what [mod_php](#apache-with-mod_php) gives, with two differences
([record 0029](docs/decisions/0029-web-server-processes.md)):

- A Symfony response reaches the client before the export: `Response::send()` ends the request of the client first. A
  script that only prints its response still waits. The process takes its next request only after the export.
- A graceful stop is `SIGQUIT`, the stop signal of the official image.

### FrankenPHP

FrankenPHP in **classic mode** (`php_server` without a worker script) starts a new script for every request, in
threads of one process.

**You set up** the [service setup](#service-setup), and in the image and the deployment:

- Install the PHP extensions in the FrankenPHP image, for example with its `install-php-extensions`. FrankenPHP uses
  a thread-safe (ZTS) PHP: `opentelemetry` 1.5.0, `apcu` 5.1.28 and `protobuf` 5.36.2 build and work there.
- Install `apcu`. All threads share the pause of the export through it: a collector that does not answer delays one
  request in 30 s by 200 ms. Without it, it delays every request.
- Set `OTEL_PHP_EXCLUDED_URLS` for the URLs of health checks.

**You get** one export for each request, at its end, as under mod_php, and the status ERROR after a fatal error
([record 0029](docs/decisions/0029-web-server-processes.md)). Differences from mod_php:

- A Symfony response reaches the client before the export, compressed or not, because FrankenPHP provides
  `fastcgi_finish_request()`, which Symfony calls. A script that only prints its response waits for the export. In
  the official image with its Caddyfile, with a collector that answered after 1 s, a Symfony response took under
  0.1 s and such a script over 1 s (local runs, 2026-12-01).
- A thread takes its next request only after the export. Count that time when you choose the number of threads.
- `php_ini` of the Caddyfile counts as php.ini for the [`#[WithSpan]` settings](#withspan). There is no `php_value`.
- `SIGTERM` and `SIGINT` finish the request in progress and export it. `SIGQUIT` loses it.

**Not supported yet: worker mode.** The above relies on PHP ending the script after each request. A worker script
serves many requests in one run of PHP, as a RoadRunner worker does, so it needs a hook that resets the scopes and
exports after each request, as the package has for [RoadRunner](#roadrunner). The package has no such hook for
FrankenPHP, and this mode is not tested.

Commands of a FrankenPHP image run in its command line PHP, see [Console commands](#console-commands).

### RoadRunner

**You set up** nothing: you keep your runtime and runner. A RoadRunner worker needs no `KBC_OTEL_TRACE_CLI`.

**You get** one [unit of work](#units-of-work) for each request. The package hooks the point where an HTTP worker of
RoadRunner waits for a request, `HttpWorkerInterface::waitRequest()`, which `PSR7Worker` calls too: when the worker
asks for the next request, the scopes that the last one left are detached and its spans are exported
([record 0018](docs/decisions/0018-roadrunner-unit-per-request.md)). The package detaches the scopes also when the
SDK is disabled.

A worker that runs as a console command needs no setup either: it gets no
[console root span](#console-commands).

Your runner:

- calls `$kernel->terminate()` before it asks for the next request, also when sending the response failed. The span
  of a request ends there, and a span that is still open is not exported;
- needs no export or scope reset of its own: delete the flush and the scope reset from it. A `forceFlush()` left
  behind costs nothing, because nothing is left to send then.

If you replace your runtime with another one and delete yours, update the code that compares `APP_RUNTIME` with your
class, for example to choose a log handler.

Tested with `spiral/roadrunner-http` 3.6.0, 4.0.0, 4.1.0, 4.2.0 and 4.2.1, and on 3.6.0 also with the runtime of
`runtime/roadrunner-symfony-nyholm` 1.0.0, where one case differs because of its runner
([record 0018](docs/decisions/0018-roadrunner-unit-per-request.md)); other versions are not tested. By default Composer refuses to install
4.2.0, because of a security advisory that matches a package it requires. The package cannot be installed with 5.0 or
newer until that has been tested. The minimum versions in `require-dev` are for the tests of the package only, not
requirements of a service.

Not covered: a worker class that implements only `PSR7WorkerInterface` and does not use the HTTP worker of
RoadRunner, and workers of other RoadRunner plugins, such as jobs or gRPC. Use a [unit of work](#units-of-work)
there.

A request that ends with the process, for example by `SIGKILL`, by `exec_ttl` or after the grace period of a
stopped server, loses its spans.

An export takes place between two requests of a worker, so the next request of that worker can wait for it. A
request with more than 2048 spans exports during the request too. With a collector that does not answer, a worker
waits 200 ms once in 30 s.

### Symfony Messenger

**You set up** the [service setup](#service-setup). There is nothing else to set up: you keep your transports and
serializers. `messenger:consume` is in the default list of [commands without a root span](#console-commands).

**You get** one [unit of work](#units-of-work) for each message. After each message of a `messenger:consume` worker,
the scopes that the message left are detached and its spans are exported
([record 0031](docs/decisions/0031-messenger-unit-per-message.md)). A worker loop of your own, without the Messenger
worker, needs a [unit of work](#units-of-work).

**The consumer continues the trace of the sender**
([record 0019](docs/decisions/0019-messenger-trace-context-in-headers.md)):

- The package wraps the serializer of every transport of `framework.messenger.transports`. It adds the W3C
  `traceparent` and `tracestate` of the sender to the headers of the message.
- On the consumer, the `CONSUME` span of the instrumentation is a child of the span of the sender. Retries and the
  failure transport stay in the same trace.
- A consumer without the package ignores the headers: deploy producers and consumers in any order, and roll back
  without losing messages.
- A message without the headers starts a new trace, also when the command of the worker has a root span. The polling
  of the transport stays out of that span too, whatever the `messenger` settings say.
- With the span suppression of the package, a first send has a `DISPATCH` span and no `SEND` span inside it.

Check these before you use the package:

- A transport that sends only the body of a message drops the headers: every message starts a new trace. Nothing
  warns about it.
- A serializer of your own is wrapped too. A result without a string `body`, or with `headers` that are no array, is
  left alone.
- **SQS FIFO queue with Symfony 6.4 or 7.4:** without a deduplication id of your own, the transport makes one from
  the body and the headers, so with the headers of the package identical messages are no longer deduplicated. Add an
  `AmazonSqsFifoStamp` with a deduplication id, or set `messenger.propagation: false`, which turns the link off for
  all transports.
- **SQS** allows 10 message attributes, and each header of a message is one.
- **`--concurrency` above 1** (Symfony 8.2): the handlers run in child processes. Messages are not linked there, and
  spans are not exported after each message. A warning of PHP about the OpenTelemetry context in a fiber was seen in
  one setup, also without these two features. Its source was not traced.
- **Batch handlers:** a retry stays in the trace of its message. The spans of the work on a batch, and the
  acknowledgements of its messages, belong to one trace at most, that of the message that filled the batch.
- While you move from dd-trace-php 1.5 or newer: the consumer also reads the context that a producer with that
  tracer sends, until all producers are moved.

### Console commands

**You set up** the [service setup](#service-setup), the stop signal of the container and, for each deployment that
runs a daemon that is not in the list of commands without a root span, `KBC_OTEL_TRACE_CLI=false`.

**You get** a root span of kind `SERVER` for every console command, named after the command, with its exit code
(`process.exit.code`) and its exception. It is ERROR when the exit code is not 0, or when a signal stops the command
([record 0017](docs/decisions/0017-console-root-spans.md)). After such a signal, the spans still open when the process
ends are ERROR too.

**A container has to stop a command with `SIGTERM`.** Symfony Console 6.4 handles `SIGINT`, `SIGTERM`, `SIGUSR1` and
`SIGUSR2`, and 7.4 and 8 also `SIGQUIT` and `SIGALRM`. Images built on the official PHP Apache images stop with
`SIGWINCH`, which no version handles, and images built on the PHP-FPM images with `SIGQUIT`, which works from 7.4 on.
The official FrankenPHP image names no stop signal, so its containers get `SIGTERM`.
Set `STOPSIGNAL SIGTERM` in the image, or `lifecycle.stopSignal` in the pod where the cluster supports it. **When
the image also serves requests under Apache or PHP-FPM**, set `lifecycle.stopSignal: SIGTERM` on the pods of the
commands and jobs, not `STOPSIGNAL` in the image: `SIGTERM` [loses the requests](#apache-with-mod_php) in progress.
With a signal that nothing handles, a command that is killed exports no spans.

**Which commands get a root span** is decided by the setting `console.untraced_commands` and the switch
`KBC_OTEL_TRACE_CLI`. The switch wins:

| `KBC_OTEL_TRACE_CLI` | Root span |
|---|---|
| unset | every command, except those of `console.untraced_commands` |
| `on` | every command: the list is ignored |
| `off` | no command |

`console.untraced_commands` is a list of command names or shell patterns (`fnmatch`): `*`, `?` and `[…]`, matched
against the whole name, in lower or upper case as written. The default is `['messenger:consume', 'cache:*',
'assets:*']`. A list in the configuration replaces it. `[]` leaves no command out, and so does an empty value (`~`):
every command is then traced, `messenger:consume` included. The list is read when the container is built, so an
environment variable cannot set it. The switch is read when each command starts, so one image can run with different
values.

```yaml
keboola_open_telemetry:
    console:
        untraced_commands: ['messenger:consume', 'cache:*', 'assets:*', 'app:worker-*']
```

| The deployment runs | Set |
|---|---|
| a cron job or another command that ends | nothing |
| a Messenger consumer (`messenger:consume`) | nothing |
| a worker or daemon with a loop of its own | add its command to the list, or `KBC_OTEL_TRACE_CLI=false` |
| every command traced, also those of the list | `KBC_OTEL_TRACE_CLI=on` |
| a RoadRunner worker | nothing |

**Keep every consumer and daemon out of the traced commands.** Otherwise one span covers the whole life of the
process, its work ends up in one trace, and the span is ERROR when a signal stops the process. Only the messages of a
[Messenger](#symfony-messenger) worker keep traces of their own even then, so `KBC_OTEL_TRACE_CLI=on` is safe for
`messenger:consume`. For a command without a root span, a signal that stops it sets no status.

In php.ini, quote the word (`"off"`) or write `0`: an unquoted `off` counts as unset there, and the package logs a
warning.

Also without a root, whatever the switch and the list say:

- every command in a [RoadRunner](#roadrunner) worker, which RoadRunner marks with the environment variable
  `RR_MODE`. A process that a worker starts inherits it, so its commands get no root either;
- a command that runs while a span is already active, such as a command run by a command, or a process that started
  its own span. The outermost command then puts its exit code and status on the local root span, unless a contrib
  instrumentation created that span.

### Command line scripts

**You set up** steps 1, 2 and 4 of the [service setup](#service-setup) and the two calls below, in a script without
Symfony Console or a job that runs in its own container. **You get** one root span for the process, exported when the
process ends.

```php
require __DIR__ . '/vendor/autoload.php';

use Keboola\OpenTelemetryBundle\Process\ProcessSpan;
use Keboola\OpenTelemetryBundle\Process\SignalExit;

SignalExit::install();
$span = ProcessSpan::start('import-data');
```

- `ProcessSpan::start()` starts the root span of the process. It continues the trace of the environment variables
  `TRACEPARENT` and `TRACESTATE`, if whoever started the process set them. A second argument, such as
  `['traceparent' => $traceParent]`, wins over them. You do not end the span.
- `SignalExit::install()` is only for scripts that handle no signals. On `SIGTERM` or `SIGINT` the script ends with
  the code 143 or 130, and its spans are exported with the status ERROR. `finally` blocks do not run. It needs the
  PHP extension `pcntl`. Without it, it returns `false` and logs a warning, and a signal loses the spans. Do not use
  it in Symfony Console commands or Messenger consumers.
- `SignalExit` works only if the process is stopped with `SIGTERM` or `SIGINT`. Docker, and common container
  runtimes of Kubernetes, stop a container with the `STOPSIGNAL` of its image. The official `php:*-apache` and
  `php:*-fpm` images set `SIGWINCH` and `SIGQUIT`: for a job in an image built on one of them, set
  `STOPSIGNAL SIGTERM`, or `lifecycle.stopSignal` of the pod where the cluster supports it. When the image also serves
  requests, set `lifecycle.stopSignal: SIGTERM` on the pod of the job only
  ([console commands](#console-commands)). Otherwise a stopped job loses its spans, or ends as if it had succeeded.
  The same holds for Symfony Console commands, which handle no `SIGWINCH`, and no `SIGQUIT` in Symfony 6.4.
- A script that is blocked in a read, such as `fgets(STDIN)`, does not react to a signal and loses its spans.
- A fatal error and an uncaught exception give the status ERROR. An exit code gives none, because PHP does not pass
  it on: set the status on `$span` before `exit()` where it matters.
- Spans made in your shutdown functions belong to the process span. A shutdown function that throws, calls `exit()`
  or ends in a fatal error stops the export: all spans of the process are lost.

[Record 0030](docs/decisions/0030-command-line-process-span-and-signals.md) has the reasons and the limits.

## Units of work

A long running process, such as a worker with a loop of its own or a daemon, marks each request, message or job as
a unit of work. If it runs as a console command, [leave it without a root span](#console-commands), or all units
join the trace of the command:

```php
use Keboola\OpenTelemetryBundle\UnitBoundary;

while ($job = $queue->next()) {
    $unit = UnitBoundary::begin();
    try {
        $handler->handle($job);
    } finally {
        $unit->end();
    }
}
```

`end()`:

- detaches every scope attached since `begin()`, also scopes that other code forgot, so the next unit does not
  continue the trace of this one;
- exports the finished spans;
- ends no span. End your spans before it: a span that is still open stays open;
- never throws. A second call does nothing.

End nested units in the reverse order of their start. Otherwise `end()` can detach scopes of the caller. It logs a
warning when the scope on which the unit began is gone. For the requests of a [RoadRunner](#roadrunner) HTTP worker and
the messages of a [Messenger](#symfony-messenger) worker the package does all this.

## Configuration

The defaults are shown, nothing is required. `app_name` and the `console`, `messenger` and `logs` settings are read when
the container is built, so an environment variable written here cannot set them. The switch of the console tracer is not
a setting here: see [`KBC_OTEL_TRACE_CLI`](#console-commands).

The parameter `app_name` can take its value from an environment variable. Then leave `app_name` out of this file. The
variable is read when the container is built: a container built in the image build keeps that value, and the build
fails when the variable and its default are not set.

```yaml
# config/packages/keboola_open_telemetry.yaml
keboola_open_telemetry:
    app_name: '%app_name%'          # the prefix of custom attributes, e.g. "my-app"
    console:
        untraced_commands: ['messenger:consume', 'cache:*', 'assets:*']   # no root span; the switch wins
    messenger:
        enabled: true               # export and scope reset after each message
        propagation: true           # the consumer continues the trace of the sender
    logs:
        processor: true             # trace ids in log records
        swap_json_formatter: true   # trace ids at the root of the JSON line
```

When the container is built, the package logs a warning if the PHP extension `protobuf` is missing, if
`guzzlehttp/guzzle` is installed without `open-telemetry/opentelemetry-auto-guzzle`, and if php.ini turns off
[`#[WithSpan]`](#withspan) while a service class uses it. The build reads the php.ini of the command line, which can
differ from the one of the web server.

## Services

| Service id | What it is |
|---|---|
| `OpenTelemetry\API\Trace\TracerProviderInterface` | `Globals::tracerProvider()`, for autowiring |
| `OpenTelemetry\Context\Propagation\TextMapPropagatorInterface` | `Globals::propagator()`, for autowiring |
| `keboola_open_telemetry.tracer` | a tracer whose instrumentation scope is `app_name` |

A definition of the application with the same id wins.

## Names

Custom attributes start with the app name, and a span name holds only values that the code knows
([record 0006](docs/decisions/0006-span-ownership-and-naming.md)):

```php
use Keboola\OpenTelemetryBundle\Naming\Attr;
use Keboola\OpenTelemetryBundle\Naming\SpanName;

$name = SpanName::known('process', $eventName, ['job.created', 'job.deleted']); // "process job.created" or "process"
$span->setAttribute(Attr::app('event'), $eventName);                            // "my-app.event"
```

`Attr::app()` works after the kernel has booted. `app_name` holds lowercase letters, digits, `_`, `.` and `-`, starts
with a letter, and must not start with a semantic-convention namespace, such as `http`, `app` or `service`. The prefix
belongs to the code: it is not `service.name`, as one codebase can run as several services, and not
`service.namespace`, the Kubernetes namespace.

## Method tracing

Trace a unit of work or a step that matters, not a small method in a loop: a span costs about 10 µs plus its export.
Both ways make a child of the current span, record an exception with the status ERROR and let it continue, and need no
setting of the service ([record 0011](docs/decisions/0011-method-tracing.md)).

### `#[WithSpan]`

For code that you own:

```php
use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;
use OpenTelemetry\API\Trace\SpanKind;

class Importer
{
    #[WithSpan]                                                   // "App\Importer::import", INTERNAL
    public function import(#[SpanAttribute('my-app.job_id')] string $jobId): void
    {
    }

    #[WithSpan('send report', SpanKind::KIND_PRODUCER, ['my-app.target' => 'mail'])]
    public function send(): void
    {
    }
}
```

- Start the keys with your app name. A bare `#[SpanAttribute]` uses the name of the parameter.
- **Do not mark a parameter that holds a secret.** [Redaction](#redaction) finds URLs and Keboola tokens under any
  key, SQL only under `db.query.text` and `db.statement`, and no password. Only strings, numbers, booleans and arrays
  are recorded, and only for arguments that the call passes. A variadic method records no argument at all, unless an
  interface declares it.
- While `OTEL_PHP_AUTOLOAD_ENABLED` is on, the package turns `opentelemetry.attr_hooks_enabled` on. A service that
  sets up its own tracer provider without that variable turns the switch on in php.ini.
- To turn the attributes off, set the switch to `Off` in php.ini, with `php_admin_value` (Apache, or an FPM pool) or
  with `php_ini` in the Caddyfile of FrankenPHP, which counts as php.ini.
  **A `php_value` of `Off` is overridden.**
- The package sets its own handlers. When php.ini names one of the two, or `php_admin_value` sets one, it sets
  neither, and logs a warning in the second case. Do not name the handlers of the OpenTelemetry API: on PHP 8.4 with
  opcache off, the CLI default, the first marked call that throws or exits can leave its span open.

**No span** is made for:

- a method or function that already has a hook, also through its class or interface: one of an instrumentation, such
  as `request()` of an HTTP client with `opentelemetry-auto-symfony`, or one of `traceMethod()`;
- an override without the attribute of a marked method of a parent class (a marked interface method covers its
  implementations);
- a closure.

With either way, a generator gets one span for each time it runs up to a `yield` or its end.

### `Spans::traceMethod()`

For code that you cannot mark, such as a method of a library, or for a name that depends on the call:

```php
use Keboola\OpenTelemetryBundle\Naming\Attr;
use Keboola\OpenTelemetryBundle\Tracing\Spans;

// in boot() of your bundle or kernel
Spans::traceMethod(
    EventProcessor::class,
    'processEvent',
    // the name holds the event only once the registry knows it; null means no span
    onStart: static function ($processor, array $args) use ($registry): ?array {
        $event = $args[0];
        if (!$event instanceof Event || !$registry->has($event->getName())) {
            return null;
        }

        return [
            'name' => 'process ' . $event->getName(),
            'attributes' => [Attr::app('event') => $event->getName()],
        ];
    },
);
```

| Argument | What it does |
|---|---|
| `onStart($object, $args)` | returns `name`, and optionally `kind` and `attributes`, or null for no span. `$object` is the class name for a static call |
| `onEnd($span, $object, $args, $returnValue, $exception)` | adds to the span before it ends |
| `flushOnEnd` | exports when the span has ended, for a unit of work of a loop |
| `isError($exception)` | false leaves the status unset; the exception is still recorded |

- The class can be an interface or a parent class, and the method can be private.
- Register while the application starts. After the first call of the method, a registration has no effect.
- Only the first registration for a class and method counts.
- A hook on a class runs around one on its interface, so on a method that an instrumentation hooks through an
  interface, your span on the class is the parent. On the same class or interface as the instrumentation, your span
  is its child.
- A callback that throws does not disturb the method. The package logs one warning per method.

## Logs

A log record written inside a span gets the `trace_id` and `span_id` (hex) of that span, also when the span is not
sampled. The package does this in two steps:

1. A Monolog processor writes the ids into `extra` when the record is created. The package puts it on every logger
   of MonologBundle, so the processor needs no setup. MonologBundle must be enabled, as in every Symfony
   application that uses Monolog. Without it, no record gets the ids.
2. A formatter moves them to the root of the JSON line. The package swaps it in for your JSON formatter, so you
   change no configuration.

### Which formatters the package swaps

When the container is built, the package looks at every `setFormatter()` call that refers to a formatter service.
This includes the `formatter` key of a MonologBundle handler. It swaps the formatter when the class of the service
is exactly one of these:

| Class of your formatter | Swapped for |
|---|---|
| `Monolog\Formatter\JsonFormatter`, for example `monolog.formatter.json` | `PlainTraceContextJsonFormatter` |
| `Keboola\ErrorControl\Monolog\Formatter\JsonFormatter` | `TraceContextJsonFormatter` |

The new formatter has the same constructor arguments, method calls and defaults. The JSON line is the same, only the
ids move to the root.

These stay as they are, and their ids stay under `extra`:

- a subclass of one of the two classes;
- any other formatter, also the default `LineFormatter` of a handler without a formatter;
- a formatter that a factory builds;
- a formatter that is not a service reference, for example one that a handler creates itself;
- the formatter of a handler that is defined inline inside another service definition.

A `trace_id` or `span_id` string that another processor writes into `extra` moves to the root as well.

`logs.swap_json_formatter: false` turns the swap off.

### Other setups

The service `keboola_open_telemetry.log_formatter` is a `TraceContextJsonFormatter`. Use it where the swap does not
apply:

```yaml
# config/packages/monolog.yaml
monolog:
    handlers:
        main:
            type: stream
            path: 'php://stderr'
            formatter: keboola_open_telemetry.log_formatter
```

It is Monolog's `JsonFormatter` with stack traces on. An exception has its trace as one string in `trace`, as with
the `JsonFormatter` of `keboola/api-error-control`.

To keep your own formatter, use the trait `Keboola\OpenTelemetryBundle\Log\MovesTraceContextToRoot` in a subclass
of Monolog's `JsonFormatter`. If your class declares `normalizeRecord()` itself, that method replaces the one of the
trait. Alias the trait method and call it:

```php
class MyFormatter extends JsonFormatter
{
    use MovesTraceContextToRoot {
        normalizeRecord as moveTraceContextToRoot;
    }

    protected function normalizeRecord(LogRecord $record): array
    {
        return $this->moveTraceContextToRoot($record) + ['app' => 'my-app'];
    }
}
```

## Check your service for leaked secrets

`Keboola\OpenTelemetryBundle\Testing\SeededCanaryTestCase` is a PHPUnit test case for your test suite
([record 0032](docs/decisions/0032-seeded-canary-test-case.md)). Plant secrets, run your code, and the test fails when
one of them is exported:

```php
use Keboola\OpenTelemetryBundle\Testing\SeededCanaryTestCase;

class TelemetrySecretsTest extends SeededCanaryTestCase
{
    public function testImportExportsNoSecret(): void
    {
        $password = $this->canary('database password');
        $webhook = $this->canary('webhook secret');

        // a new PHP process, whose telemetry goes to a receiver of this test
        $run = $this->runPhp(
            ['bin/console', 'app:import', '--webhook=https://example.com/hooks/' . $webhook],
            ['DATABASE_PASSWORD' => $password, 'APP_ENV' => 'test'],
        );

        self::assertSame(1, $run->exitCode, $run->errorOutput);
        // the code was traced: without its spans, a canary is absent for no good reason
        self::assertContains('app:import', $this->exportedSpanNames());
        $this->assertNoCanaryExported();
    }
}
```

| Method | What it does |
|---|---|
| `canary($label)` | a new secret, of lower case letters and digits |
| `watchSecret($label, $secret)` | watches for a secret of your own, also URL encoded and JSON escaped |
| `runPhp($arguments, $environment)` | runs `php` and waits for its end; the process gets no `OTEL_*` variable of the test, so pass those that it needs; returns the exit code and the output |
| `telemetryEnvironment()` | the environment for a process that you start yourself, such as a server |
| `exportedSpanNames()`, `exportedTraces()` | what arrived, to check that your code was traced |
| `assertNoCanaryExported($knownLeaks)` | fails when a canary is in a span or resource that was exported, or in a metric or log record when the process exports them; also when no span arrived, and when a process logged an error of OpenTelemetry |
| `collectLog($log)`, `assertNoCanaryInLogs($knownLeaks)` | the same for the output of the processes and for logs that you add; the package does not redact logs |

- `$knownLeaks` maps the label of a canary to the reason why it may leave, such as a limit of
  [record 0027](docs/decisions/0027-redaction-rules.md). Such a canary **must** be found, so the list stays true.
- Put canaries where your service has secrets: URLs and headers of the calls that it makes and receives, SQL, error
  messages, messages of queues. Make the code fail too, because errors repeat what they got.
- Always assert the exit code and the names of the spans that you expect: a killed process can export only a part.
- Stop a server, or wait for its export, before you assert, and pass its log to `collectLog()`, or a failed export
  of the server is not seen. Do not give it other `OTEL_*` settings.
- The secret is not found when it is encoded another way, such as base64, or cut short.
- Your test suite needs PHPUnit, and the process the extension `opentelemetry`. Tested with PHPUnit 10.5, 11.5 and 12.5.

## Development

The library has its own Docker image, because it needs the `opentelemetry` extension. One Compose service runs every
suite, with PHP 8.2 unless the `PHP_VERSION` variable names another version.

```bash
docker compose build dev-opentelemetry-bundle
docker compose run --rm --no-deps dev-opentelemetry-bundle bash -c 'composer install && composer ci'
docker compose run --rm dev-opentelemetry-bundle bash -c 'composer install && composer tests-integration'
docker compose run --rm dev-opentelemetry-bundle bash -c 'composer install && composer tests-web'

PHP_VERSION=8.4 docker compose build dev-opentelemetry-bundle
PHP_VERSION=8.4 docker compose run --rm --no-deps dev-opentelemetry-bundle bash -c 'composer update && composer ci'
```

No other environment variables are needed. The service starts a MySQL server, which `--no-deps` leaves out.

## License

MIT licensed, see [LICENSE](./LICENSE) file.

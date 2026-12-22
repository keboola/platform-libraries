# Keboola OpenTelemetry Bundle

One shared OpenTelemetry package for the PHP services of Keboola: web requests under Apache with mod_php, PHP-FPM,
FrankenPHP (classic mode) and RoadRunner, Symfony Messenger consumers, console commands and command line scripts. The
package sets up the OpenTelemetry SDK, redacts secrets, exports the spans at the end of each unit of work, links the
spans of a Messenger message to its sender, and writes the trace ids into the logs. See [Run modes](#run-modes).

## Contents

- [Status](#status)
- [Installation](#installation)
- [Requirements](#requirements)
- [Configuration](#configuration): [Symfony](#symfony-configuration), [environment and php.ini](#environment-and-phpini),
  [excluded URLs](#excluded-urls)
- [Run modes](#run-modes) and [units of work](#units-of-work)
- [Spans of your code](#spans-of-your-code)
- [Request spans](#request-spans)
- [HTTP client and database spans](#http-client-and-database-spans)
- [Logs](#logs)
- [How it works](#how-it-works)
- [Test that your service exports](#test-that-your-service-exports)
- [Check your service for leaked secrets](#check-your-service-for-leaked-secrets)
- [Turn it off](#turn-it-off)
- [Limits](#limits)
- [Troubleshooting](#troubleshooting)
- [Public API](#public-api)
- [Design decisions, development, license](#design-decisions)

## Status

**0.x: settings and API can change in a minor version.** `composer require` writes a constraint such as `^0.<minor>`,
which takes no newer minor version: raise it by hand.

What a service gets:

- One export per request under [Apache with mod_php](#apache-with-mod_php), [PHP-FPM](#php-fpm),
  [FrankenPHP](#frankenphp) in classic mode and [RoadRunner](#roadrunner).
- The export after each [Symfony Messenger](#symfony-messenger) message, and the link from the sender of a message to
  its consumer.
- A root span for [console commands](#console-commands) and for [command line scripts](#command-line-scripts), with
  signal handling.
- [Spans for your methods](#spans-of-your-code), a [unit of work](#units-of-work) for your own worker loop, and
  [HTTP client and database spans](#http-client-and-database-spans).
- [Redaction](#redaction) of secrets in every span before the export, and a
  [test case](#check-your-service-for-leaked-secrets) that proves which secrets a service exports.
- The trace ids in the [JSON logs](#logs).
- A [test case](#test-that-your-service-exports) that proves a service exports its spans.

## Installation

Do the steps in this order. Symfony Flex registers the bundle while `composer require` runs, and the container then
needs `app_name`.

1. Name the application. The name is the prefix of your [custom attributes](#names-and-attributes). Add the container
   parameter to `config/services.yaml`:

    ```yaml
    parameters:
        app_name: my-app
    ```

    Use the parameter, not the bundle configuration. A `config/packages/keboola_open_telemetry.yaml` that exists
    before the bundle is registered fails the build of the container.

2. In the image, install the PHP extensions **before** `composer install`. The package requires `opentelemetry`, so
   Composer refuses to install it without the extension:

    ```dockerfile
    COPY --from=ghcr.io/mlocati/php-extension-installer:2.13.4 /usr/bin/install-php-extensions /usr/local/bin/
    RUN install-php-extensions @composer-2 opentelemetry protobuf apcu pcntl
    ```

    `protobuf` makes the export much cheaper. `apcu` is for Apache, PHP-FPM and FrankenPHP. `pcntl` is for commands
    and scripts. See [Requirements](#requirements).

3. Tell Composer what to do with the two Composer plugins that the packages bring. This stops Composer from
   asking. The commands add to the `allow-plugins` that the skeleton already has, and Symfony Flex stays allowed:

    ```bash
    composer config allow-plugins.php-http/discovery false
    composer config allow-plugins.tbachert/spi true
    ```

    The package works whether `tbachert/spi` is allowed or not: it registers what it needs from the SDK itself.

4. Require the package:

    ```bash
    composer require keboola/opentelemetry-bundle
    ```

    It brings everything the spans need: the instrumentations of Symfony, Guzzle and PDO, and Guzzle as the HTTP
    client of the export. Do not require `open-telemetry/api` or the instrumentations in the service: the package
    sets their versions ([record 0034](docs/decisions/0034-package-owns-instrumentation-versions.md)).

5. Without Flex, register the bundle in `config/bundles.php`:

    ```php
    Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle::class => ['all' => true],
    ```

6. In the deployment, turn the SDK on and tell it where to send the spans and who the service is:

    ```
    OTEL_PHP_AUTOLOAD_ENABLED=true
    OTEL_EXPORTER_OTLP_ENDPOINT=http://collector.example:4318
    OTEL_SERVICE_NAME=importer-api
    ```

    Set them in the environment of the PHP process or in php.ini. **`OTEL_PHP_AUTOLOAD_ENABLED` in `.env` exports
    nothing and logs no warning:** the SDK reads it while Composer loads, before Symfony reads `.env`. Set no other
    `OTEL_*` variable: the package has [defaults](#environment-and-phpini). A web server also sets
    `OTEL_PHP_EXCLUDED_URLS` for its health checks. A daemon that is not a Messenger consumer goes into
    [`console.untraced_commands`](#console-commands).

7. Check it locally. With `OTEL_TRACES_EXPORTER=console`, a command prints its spans, redacted, on standard output:

    ```bash
    OTEL_PHP_AUTOLOAD_ENABLED=true OTEL_TRACES_EXPORTER=console bin/console about
    ```

    The `console` exporter does not send anything, so this does not prove that the collector receives the spans.
    `bin/console cache:clear` prints the [warnings of the build](#where-the-warnings-go).

8. Add the [export test](#test-that-your-service-exports) to the test suite. Every service has it.

After you add the bundle to an application that has a cached container, clear `var/cache`.

## Requirements

- PHP 8.2 or newer
- Symfony 6.4.3 or newer 6.4, 7.4 or 8
- Monolog 3.9 or newer
- The PHP extension `opentelemetry` 1.5 or newer. The package cannot be installed without it
  ([record 0026](docs/decisions/0026-auto-symfony-picked.md)).
- The PHP extension `pdo`, which `open-telemetry/opentelemetry-auto-pdo` needs.
- Recommended PHP extensions: `protobuf` (makes the export much cheaper, see
  [record 0024](docs/decisions/0024-protobuf-extension-recommended.md)), `apcu` (web servers except RoadRunner: shares
  the pause of the export between requests), `pcntl` (commands: without it, a signal ends the process and its spans are
  lost).

## Configuration

### Symfony configuration

Every setting is read when the container is built. An environment variable cannot set one: the build fails with
"keboola_open_telemetry.<setting> is read when the container is built". Only `app_name` is required, and the
`app_name` container parameter gives it.

| Setting | Type | Default | Rule | What it does |
|---|---|---|---|---|
| `app_name` | string | the container parameter `app_name` | Lowercase letters, digits, `_`, `.` and `-`, starting with a letter. It must not start with a semantic-convention namespace, such as `http`, `app` or `service`. | The prefix of custom attributes (`Attr::app()`) and the scope of the tracer `keboola_open_telemetry.tracer`. Without the parameter and without this setting, the build fails. |
| `console.untraced_commands` | list of strings | `['messenger:consume', 'cache:*', 'assets:*']` | Names or shell patterns (`*`, `?`, `[…]`), matched against the whole name of the command, not an alias, and case sensitive. A list replaces the default. `[]` or `~` leaves no command of the list out; commands with `#[UntracedCommand]` stay untraced. | The commands that get no root span while `KBC_OTEL_TRACE_CLI` is unset ([console commands](#console-commands)). |
| `build_warnings.missing_protobuf` | bool | `true` | | `false` turns off the build warning about a missing PHP extension `protobuf`. The other warnings of the build stay ([record 0037](docs/decisions/0037-build-warning-about-protobuf-can-be-turned-off.md)). |
| `messenger.enabled` | bool | `true` | | After each message of `messenger:consume`: detach the scopes that the message left and export its spans. With `false`, a worker exports at 2048 spans and when it ends. |
| `messenger.propagation` | bool | `true` | | Adds `traceparent` and `tracestate` to the messages of every transport, and continues the trace of the sender on the consumer. `false` turns it off for all transports. |
| `logs.processor` | bool | `true` | | Writes `trace_id` and `span_id` into `extra` of every log record of MonologBundle. |
| `logs.decorate_json_formatter` | bool | `true` | | Wraps each `JsonFormatter` of a handler, so the ids are at the root of the JSON line. |

```yaml
# config/packages/keboola_open_telemetry.yaml
keboola_open_telemetry:
    app_name: '%app_name%'          # the prefix of custom attributes, e.g. "my-app"
    console:
        untraced_commands: ['messenger:consume', 'cache:*', 'assets:*']   # no root span; the switch wins
    build_warnings:
        missing_protobuf: true      # false: no warning when the extension protobuf is missing
    messenger:
        enabled: true               # export and scope reset after each message
        propagation: true           # the consumer continues the trace of the sender
    logs:
        processor: true             # trace ids in log records
        decorate_json_formatter: true   # trace ids at the root of the JSON line
```

The defaults are shown. The parameter `app_name` can take its value from an environment variable. Then leave
`app_name` out of this file. The variable is read when the container is built: a container built in the image build
keeps that value, and the build fails when the variable and its default are not set.

When the container is built, the package logs a warning if the PHP extension `protobuf` is missing (a service that has
decided against it sets `build_warnings.missing_protobuf: false`), and if php.ini
turns off [`#[WithSpan]`](#withspan) while a service class uses it. These warnings do not depend on `OTEL_PHP_AUTOLOAD_ENABLED`, because the image build does not have the
environment of the deployment ([record 0024](docs/decisions/0024-protobuf-extension-recommended.md)). The build reads
the php.ini of the command line, which can differ from the one of the web server.

### Environment and php.ini

Each name is read from the environment of the process or from php.ini. The names that are read while Composer loads
cannot come from `.env`: Symfony reads it later. The names that are read later can, such as
`OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_SERVICE_NAME`. The column **Read** says when.

| Name | Values | Default | Set by | Read | What it does |
|---|---|---|---|---|---|
| `OTEL_PHP_AUTOLOAD_ENABLED` | `true`, `false` | `false` | the deployment | when Composer loads | Turns the SDK on. The on/off switch of a deployment ([Turn it off](#turn-it-off)). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | URL | `http://localhost:4318` (SDK) | the deployment | when the SDK builds its exporter | The collector. |
| `OTEL_SERVICE_NAME` | string | `unknown_service:php` (SDK) | the deployment | at the first span | `service.name` of the resource. It is not `app_name`. |
| `OTEL_PHP_EXCLUDED_URLS` | regular expressions, comma separated, matched against the request URI | none | the deployment of a web server or a [RoadRunner](#roadrunner) worker | when Composer loads | Requests without spans, such as health checks. A web server sets up no SDK for them. A worker that serves a Symfony kernel makes no span for them ([record 0050](docs/decisions/0050-excluded-urls-for-each-request.md)). The URI includes the query string. Example: `/health-check$`. |
| `OTEL_SDK_DISABLED` | `true`, `false` | `false` | the deployment | by the package when Composer loads, by the SDK when it builds its providers | `true`: no span is made or exported. The instrumentations still run ([Turn it off](#turn-it-off)). |
| `KBC_OTEL_TRACE_CLI` | boolean¹ | unset | the deployment of a command | when each command starts | Unset: `console.untraced_commands` and `#[UntracedCommand]` decide. `on`: every command gets a root span. `off`: no command does ([console commands](#console-commands)). |
| `KBC_OTEL_REDACTION` | `on`, `off`¹, or a list of areas: `url`, `error`, `header`, `sql`, `token`, `process` | `on` | the deployment | once, when Composer loads² | The areas of redaction that are on. `off` exports secrets. An unknown value warns and gives `on` ([redaction](#redaction)). |
| `KBC_OTEL_EXPORT_BREAKER` | boolean¹ | `on` | the deployment | once, when Composer loads² | `off`: every export tries the collector, also after failed ones ([export breaker](#export-breaker)). |
| `KBC_OTEL_EXPORT_BREAKER_PAUSE` | whole number, 1 to 86400 | `30` | the deployment | once, when Composer loads² | Seconds without export after two failed ones. While `OTEL_PHP_AUTOLOAD_ENABLED` is on, another value warns and gives 30. |
| `KBC_OTEL_PDO_DROP_HELPER_SPANS` | boolean¹ | `on` | the deployment | at every export | Drops the successful `PDO::prepare` and `PDOStatement::fetchAll` spans, in the `otlp` exporter only. It has no effect while `OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS` is false ([record 0023](docs/decisions/0023-drop-successful-pdo-helper-spans.md)). |
| `KBC_OTEL_SPAN_LIMIT` | whole number, 1 to 1000000, or `0`/`off` | `1000` | the deployment | once, when Composer loads² | The most spans that a local root span and the spans under it make, the root included. The spans over it are not made, and the root gets their number as `keboola.spans_dropped`. `0` or `off` (also unquoted in php.ini): no limit. While `OTEL_PHP_AUTOLOAD_ENABLED` is on, another value warns and gives 1000 ([record 0049](docs/decisions/0049-span-limit-per-local-root.md)). |
| `OTEL_PROPAGATORS` | list | `tracecontext` (SDK: `tracecontext,baggage`) | the package | when the SDK builds its providers | Leave unset: a value in a deployment template hides the default of the package ([record 0028](docs/decisions/0028-package-owns-its-otel-defaults.md)). |
| `OTEL_TRACES_SAMPLER` | sampler | `always_on` (SDK: `parentbased_always_on`) | the package | the same | Leave unset. |
| `OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY` | strategy | `kbc_spankind` (SDK: none) | the package | the same | Leave unset. A service whose deployment template sets the variable (a shared Helm helper sets `spankind`) loses the start rule. `kbc_spankind` is `spankind` for server, producer and consumer spans (a client span inside a client span is exported, record 0051), plus no client span without a parent (record 0043) and the span limit (record 0049). Another value turns both rules off: the `otlp` exporter still drops those spans, but their requests carry a `traceparent`, and there is no span limit. It also turns off `OTEL_PHP_EXCLUDED_URLS` for the requests of a worker. |
| `OTEL_BSP_SCHEDULE_DELAY` | milliseconds | `600000` (SDK: `5000`) | the package | the same | Leave unset. Spans are exported at the end of a unit of work. |
| `OTEL_BSP_MAX_QUEUE_SIZE` | number | `2048` (SDK: `2048`) | the package | the same | Leave unset. |
| `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` | number | `2048` (SDK: `512`) | the package | the same | Leave unset. |
| `OTEL_METRICS_EXPORTER`, `OTEL_LOGS_EXPORTER` | exporter | `none` (SDK: `otlp`) | the package | the same | Leave unset. The package handles traces only. |
| `OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS` | `true`, `false` | `true` (SDK: `false`) | the package | the same | Leave unset. |
| `OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` | milliseconds | while neither is set, `3000` in the command line and `200` in web servers and RoadRunner workers (SDK: `10000`) | the package | when the SDK builds its exporter | The `otlp` span exporter waits at most this long and makes **no retry**. The retries cannot be changed. Leave both unset, unless a web service needs more time, or someone waits for a command and it needs less: a daemon of your own that answers clients, the command of a Kubernetes exec probe (1 s by default), or a command that a request starts and waits for. |
| `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` | `http/protobuf`, `http/json` | `http/protobuf` | the deployment | when the SDK builds its exporter | The protocol of the `otlp` exporter. The package wraps the transport that it selects. |
| `OTEL_TRACES_EXPORTER` | `otlp`, `console`, `none` | `otlp` | a developer | when the SDK builds its exporter | `console` prints the spans on standard output, redacted. |
| `OTEL_PHP_LOG_DESTINATION` | `default` (PHP `error_log()`), `error_log`, `stderr`, `stdout`, `none` | `default` | a developer | when the first warning is written | Where the warnings of the SDK and of the package go ([Troubleshooting](#troubleshooting)). |
| `OTEL_LOG_LEVEL` | `debug` to `emergency`, `none` | `info` | a developer | when the first warning is written | The lowest level of those warnings. |
| `TRACEPARENT`, `TRACESTATE` | W3C trace context | none | whoever starts a command line script | when the script starts | `ProcessSpan::start()` continues that trace. |
| `RR_MODE` | any | none | RoadRunner, for its workers and their child processes | when each command starts | No command there gets a root span. |
| `opentelemetry.attr_hooks_enabled` (php.ini only) | `On`, `Off` | turned on by the package while `OTEL_PHP_AUTOLOAD_ENABLED` is on | the deployment | when Composer loads | `#[WithSpan]` and `#[SpanAttribute]`. Set it to `Off` with `php_admin_value`, or in php.ini, to turn them off; a `php_value` of `Off` is overridden. |
| `opentelemetry.attr_pre_handler_function`, `opentelemetry.attr_post_handler_function` (php.ini only) | function names | the handlers of the package, while the attributes are on | nobody | when Composer loads | Leave them unset. When php.ini names one, the package sets neither ([record 0011](docs/decisions/0011-method-tracing.md)). |

¹ `true`/`false`, `on`/`off`, `1`/`0`, `yes`/`no`, in any case. While `OTEL_PHP_AUTOLOAD_ENABLED` is on, another value logs a warning, and the default is used.
`KBC_OTEL_REDACTION` warns about another value when the exporter is built, and turns every area on.
In php.ini, quote the word (`"off"`) or write `0`: php.ini makes an unquoted `off` empty, which counts as unset and logs
a warning.

² A `.env` file and `putenv()` come too late. Not read while `OTEL_SDK_DISABLED=true`.

The `OTEL_*` settings accept only what the SDK accepts. A value that a framework loads from `.env` after Composer
still wins over a default of the package, for the names that are read when the SDK builds its providers.

**Not supported:** the transaction span of the SDK (`OTEL_PHP_TRANSACTION_SPAN_ENABLED`,
`OTEL_PHP_TRANSACTION_SPAN_ENABLED_CLI` and the deprecated `OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN`) and
`OTEL_CONFIG_FILE`. With them, spans can be exported **without redaction**. The package logs a warning while
`OTEL_PHP_AUTOLOAD_ENABLED` is on.

### Excluded URLs

`OTEL_PHP_EXCLUDED_URLS` lists the requests that need no spans, such as health checks and metrics endpoints. It is a
comma-separated list of regular expressions. Each entry is matched against the request URI: the path and the query
string, **without scheme and host**, as the client sent it (not decoded). A web server gives the SDK that value as
`$_SERVER['REQUEST_URI']`. In a [RoadRunner](#roadrunner) worker the package matches `Request::getRequestUri()` of
the Symfony request, which is the same value. The two differ only for a request that has an absolute URI in its
request line, as some proxies send: Symfony drops scheme and host, `REQUEST_URI` keeps them.

- An entry is **not anchored**: `/health-check` matches anywhere in the URI. Write `^` for the start and `$` for the
  end.
- The SDK matches with `preg_match('|<entry>|', $uri)`, so `|` is the delimiter and **an entry cannot contain `|`**:
  no alternation, no `(a|b)`. List two entries instead. `\|` is a literal pipe. The package drops an entry with a
  bare `|` in a worker and logs a warning.
- A comma separates entries, so an entry cannot contain one. Spaces around an entry are removed.
- **No empty entry.** `^/health-check$,` has an empty second entry. A web server takes it as a match for every URI, so
  no request is traced. A worker ignores an empty entry and logs a warning at start, so a trailing comma does not turn
  off all traces there. Remove the comma.
- An entry with a host, such as `^https://example.com/health-check$`, never matches in a worker.

| Setting | Matches | Does not match |
|---|---|---|
| `^/health-check$` | `/health-check` | `/health-check?probe=1`, `/health-check/`, `/v2/health-check` |
| `^/health-check$,^/metrics$` | `/health-check`, `/metrics` | `/metrics?format=text`, `/metrics/x`, `/other` |
| `^/internal/` | `/internal/`, `/internal/ping` | `/internal`, `/api/internal/x` |
| `^/health-check(\?.*)?$` | `/health-check`, `/health-check?probe=1` | `/health-check/`, `/health-check-report` |
| `/health-check` | `/health-check`, `/v2/health-check-report`, `/api/health-check`, `/x?next=/health-check` | |

The last row is the trap of an entry without anchors. The fourth row is the entry for a probe that may add a query
string. Do not write it as `^/health-check(\?|$)`: the `|` breaks the entry.

In the environment, quote the value, because the shell reads `$`:

```bash
export OTEL_PHP_EXCLUDED_URLS='^/health-check$,^/metrics$'
```

In php.ini the name is the same, with the value in double quotes:

```ini
OTEL_PHP_EXCLUDED_URLS = "^/health-check$,^/metrics$"
```

`OTEL_PHP_EXCLUDED_REQUEST_HEADERS` has no per-request effect in a worker: the SDK reads it once, when PHP starts, and
never in the command line.

Under Apache, PHP-FPM and FrankenPHP (classic mode) the SDK is not set up for a match. In a worker the SDK stays on,
and the package makes no span for a match ([RoadRunner](#roadrunner),
[record 0050](docs/decisions/0050-excluded-urls-for-each-request.md)).

## Run modes

A unit of work is a request, a message or a process. The package exports at its end, with the same exporter, redaction
and logs in every mode ([record 0002](docs/decisions/0002-one-package-for-every-run-mode.md),
[record 0012](docs/decisions/0012-export-at-unit-end-with-circuit-breaker.md)). Every mode starts with the
[installation](#installation); a command line script needs no bundle registration.

| Mode | Unit of work | What the service adds |
|---|---|---|
| [Apache with mod_php](#apache-with-mod_php) | request | `apcu`, excluded URLs |
| [PHP-FPM](#php-fpm) | request | `apcu`, excluded URLs, `process_control_timeout` |
| [FrankenPHP](#frankenphp), classic mode | request | `apcu`, excluded URLs |
| [RoadRunner](#roadrunner) | request | nothing |
| [Symfony Messenger](#symfony-messenger) consumer | message | nothing |
| [Console commands](#console-commands), such as cron jobs | command | `SIGTERM` as stop signal |
| [Command line scripts](#command-line-scripts) | process | two calls in the script, `SIGTERM` as stop signal |
| A worker loop of your own, or another daemon | what you mark | [units of work](#units-of-work), and its command in `console.untraced_commands` where it is a console command |

### Apache with mod_php

**You set up** the [installation](#installation), and in the image and the deployment:

- Install the PHP extension `apcu`: the processes share the [pause of the export](#export-breaker).
- Set `OTEL_PHP_EXCLUDED_URLS` for the URLs of health checks. For them the SDK is not set up.

**You get** one export for each request, at its end, in the process that served it
([record 0029](docs/decisions/0029-web-server-processes.md)). Only a request with more than 2048 spans also exports
during its work. A request that ends with a fatal error is exported with the status ERROR.

The export runs after the application is done, and the client usually waits for it, which takes milliseconds while the
collector answers. The process takes its next request only after the export. Which responses reach the client before
the export is in the record.

A graceful stop (`SIGWINCH`, the stop signal of the official image) finishes the requests in progress and exports
them. `SIGTERM` loses them.

### PHP-FPM

**You set up** the [installation](#installation), and in the image and the deployment:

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

**You set up** the [installation](#installation), and in the image and the deployment:

- Install the PHP extensions in the FrankenPHP image, for example with its `install-php-extensions`. FrankenPHP uses
  a thread-safe (ZTS) PHP: `opentelemetry` 1.5.0, `apcu` 5.1.28 and `protobuf` 5.36.2 build and work there.
- Install `apcu`: all threads share the [pause of the export](#export-breaker) through it.
- Set `OTEL_PHP_EXCLUDED_URLS` for the URLs of health checks.

**You get** one export for each request, at its end, as under mod_php, and the status ERROR after a fatal error
([record 0029](docs/decisions/0029-web-server-processes.md)). Differences from mod_php:

- A Symfony response reaches the client before the export, compressed or not, because FrankenPHP provides
  `fastcgi_finish_request()`, which Symfony calls. A script that only prints its response waits for the export.
- A thread takes its next request only after the export. Count that time when you choose the number of threads.
- `php_ini` of the Caddyfile counts as php.ini for the [`#[WithSpan]` settings](#withspan). There is no `php_value`.
- `SIGTERM` and `SIGINT` finish the request in progress and export it. `SIGQUIT` loses it.

The worker mode of FrankenPHP is not supported ([Limits](#limits)). Commands of a FrankenPHP image run in its command
line PHP, see [Console commands](#console-commands).

### RoadRunner

**You set up** nothing: you keep your runtime and runner. A RoadRunner worker needs no `KBC_OTEL_TRACE_CLI`.

**You get** one [unit of work](#units-of-work) for each request. The package hooks the point where an HTTP worker of
RoadRunner waits for a request, `HttpWorkerInterface::waitRequest()`, which `PSR7Worker` calls too: when the worker
asks for the next request, the scopes that the last one left are detached and its spans are exported
([record 0018](docs/decisions/0018-roadrunner-unit-per-request.md)). The package detaches the scopes also when the
SDK is disabled.

A worker that runs as a console command needs no setup either: it gets no
[console root span](#console-commands).

`OTEL_PHP_EXCLUDED_URLS` works for each request of the worker, as it does in a web server: a request that matches it
makes no span, and the next request is traced as usual. The package matches `getRequestUri()` of each main request
against the list when the kernel of the application handles it, and suppresses every span until `terminate()`
([record 0050](docs/decisions/0050-excluded-urls-for-each-request.md)). Without it, the SDK matches the list once,
when the worker starts, and nothing matches. It needs the application kernel (`Kernel::handle()`, or a decorator of
it): a runner that calls an `HttpKernel` directly still gets the server span of an excluded request.

Your runner:

- calls `$kernel->terminate()` before it asks for the next request, also when sending the response failed. The span
  of a request ends there, and a span that is still open is not exported;
- needs no export or scope reset of its own. A `forceFlush()` that it has costs nothing, because nothing is left to
  send then.

If your runner replaces another runtime, update the code that compares `APP_RUNTIME` with the class of the runtime,
for example to choose a log handler.

The tested versions of `spiral/roadrunner-http` are in the record. The package cannot be installed with 5.0 or newer,
which is not tested. The minimum versions in `require-dev` are for the tests of the package only.

An export takes place between two requests of a worker, so the next request of that worker can wait for it. A
request with more than 2048 spans exports during the request too.

### Symfony Messenger

**You set up** the [installation](#installation). There is nothing else to set up: you keep your transports and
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
- A client span without a parent is not made, in a worker too: the polls of a transport, such as the requests of an
  HTTP transport and the queries of the Doctrine transport, make no span, failed ones included. Everything inside a
  message is exported ([record 0043](docs/decisions/0043-root-client-spans-not-exported.md)).
- With the span suppression of the package, a first send has a `DISPATCH` span and no `SEND` span inside it.
- The consumer also reads the context that a producer with dd-trace-php 1.5 or newer sends.

**The `CONSUME` span has the attributes of messaging**
([record 0041](docs/decisions/0041-messenger-consume-span-messaging-attributes.md)). The package adds them to the
`CONSUME` span of every received message, whatever its transport: a message of a worker, with or without `--bus`, and
also a message that a `sync://` transport hands to the bus, with the name of that transport:

- `messaging.operation.type` and `messaging.operation.name`: `process`.
- `messaging.destination.name`: the name of the transport in your configuration, such as `async`. It is not the name of
  the queue of the broker, and the package never reads the DSN.
- `messaging.system`: `aws_sqs` for `symfony/amazon-sqs-messenger`, `gcp_pubsub` for `petitpress/gps-messenger-bundle`,
  `servicebus` for `aymdev/messenger-azure-bundle`. It is left out when it is not certain: for other transports, for a
  message from the failure transport, and for a message with the stamps of two brokers. One message that is routed to
  Azure Service Bus and to another transport still says `servicebus` on the copy of the other transport.
- No message id: for SQS it is a receipt handle.

The limits of this mode are in [Limits](#limits).

### Console commands

**You set up** the [installation](#installation), the [stop signal](#stop-signals) and, for each daemon that is not a
Messenger consumer, either `#[UntracedCommand]` on its class or its command in `console.untraced_commands`.

**You get** a root span of kind `SERVER` for every console command, named after the command, with its exit code
(`process.exit.code`) and its exception. It is ERROR when the exit code is not 0, or when a signal stops the command
([record 0017](docs/decisions/0017-console-root-spans.md)). After such a signal, the spans still open when the process
ends are ERROR too. A command that handles a signal, goes on and exits with 0 is not ERROR. To stop on a signal, return
the exit code from `handleSignal()` and do not call `exit()` there, or the stop is not seen
([record 0045](docs/decisions/0045-signal-that-a-command-survives.md)).

**The root span starts at `Application::run()`**, not at the command, so the work that your own `doRun()` does around
`parent::doRun()`, such as a run lock, is part of the trace of the command and not a set of loose root spans
([record 0044](docs/decisions/0044-console-root-span-starts-at-application-run.md)). So the duration of the root span is
that of the whole `run()`: when you update from 0.2, dashboards, monitors and SLOs on the duration of command spans can
move a little. The span is named `console` until
the command is known. Two limits: the boot of the kernel before `run()` is not covered, and for a command without a
root span the span of the run is dropped with everything in it. A run with no COMMAND event, e.g. `--version` or an
unknown command, is dropped unless it ends with an error; `list` and `help` are ordinary commands. A bare console application, one without the console tracer of this bundle (a plain `Application`, a
`SingleCommandApplication`), is untraced unless `KBC_OTEL_TRACE_CLI=on`. A command that your own code runs before
the command that was asked for (in `doRun()`, in an override of `doRunCommand()`, in a listener of the command event,
or with the `run()` of another application) is part of the run of that command, in any application. A value that your
own `doRun()` puts into the OpenTelemetry context is not seen by an untraced command or a bare one.

**In your tests:** `ApplicationTester` calls `Application::run()`, so with an SDK tracer provider set as global in the
PHPUnit process you see the span of the run too. Only the `otlp` exporter drops the spans of a dropped run: another one,
such as an in-memory exporter, gets them, also for an untraced command. `CommandTester` starts no such span.

**Which commands get a root span** is decided by the setting `console.untraced_commands` and the switch
`KBC_OTEL_TRACE_CLI`. The switch wins:

| `KBC_OTEL_TRACE_CLI` | Root span |
|---|---|
| unset | every command, except those of `console.untraced_commands` and those with `#[UntracedCommand]` |
| `on` | every command: the list and the attribute are ignored |
| `off` | no command |

The list is a [Symfony setting](#symfony-configuration), read when the container is built. The switch is read when
each command starts, so one image can run with different values. Prefer the list or the attribute: they need no
setting of the deployment.

```yaml
keboola_open_telemetry:
    console:
        untraced_commands: ['messenger:consume', 'cache:*', 'assets:*', 'app:worker-*']
```

| The deployment runs | Set |
|---|---|
| a cron job or another command that ends | nothing |
| a Messenger consumer (`messenger:consume`) | nothing |
| a worker or daemon with a loop of its own | mark its class with `#[UntracedCommand]`, add its command to the list, or set `KBC_OTEL_TRACE_CLI=off` for that deployment |
| every command traced, also those of the list | `KBC_OTEL_TRACE_CLI=on` |
| a RoadRunner worker | nothing |

The attribute `Keboola\OpenTelemetryBundle\Console\UntracedCommand` is for the commands of your own service. On a
class, it marks every command of the class, and of the classes that extend it, so one mark on the base class of your
daemons covers all of them. On a method (Symfony 8.1 and newer, where one class defines several commands), it marks
the command of that method only. On `__invoke()` of an invokable command (Symfony 7.4 and newer), it marks that
command. A mark counts only where it is written: a plain closure does not take the mark of its object. The list stays
for commands of other packages and for patterns. A marked command is treated like a command of the list in every way
([record 0036](docs/decisions/0036-untraced-command-attribute.md)).

```php
#[AsCommand('app:queue:receive')]
#[UntracedCommand]
class QueueReceiveCommand extends Command

class QueueCommands
{
    #[AsCommand('app:queue:receive')]
    #[UntracedCommand]   // only this command
    public function receive(): int
    ...

    #[AsCommand('app:queue:purge')]
    public function purge(): int
    ...
}
```

**Keep every consumer and daemon out of the traced commands.** Otherwise one span covers the whole life of the
process, its work ends up in one trace, and the span is ERROR when a signal stops the process. Only the messages of a
[Messenger](#symfony-messenger) worker keep traces of their own even then, so `KBC_OTEL_TRACE_CLI=on` is safe for
`messenger:consume`. For a command without a root span, a signal that stops it sets no status.

Also without a root, whatever the switch and the list say:

- every command in a [RoadRunner](#roadrunner) worker, which RoadRunner marks with the environment variable
  `RR_MODE`. A process that a worker starts inherits it, so its commands get no root either;
- a command that runs while a span is already active, such as a command run by a command, or a process that started
  its own span. The outermost command then puts its exit code and status on the local root span, unless a contrib
  instrumentation created that span.

#### Stop signals

**A container has to stop a command with `SIGTERM`.** Symfony Console 6.4 handles `SIGINT`, `SIGTERM`, `SIGUSR1` and
`SIGUSR2`, and 7.4 and 8 also `SIGQUIT` and `SIGALRM`. Images built on the official PHP Apache images stop with
`SIGWINCH`, which no version handles, and images built on the PHP-FPM images with `SIGQUIT`, which works from 7.4 on.
The official FrankenPHP image names no stop signal, so its containers get `SIGTERM`. Set `STOPSIGNAL SIGTERM` in the
image, or `lifecycle.stopSignal` in the pod where the cluster supports it. **When the image also serves requests under
Apache or PHP-FPM**, set `lifecycle.stopSignal: SIGTERM` on the pods of the commands and jobs, not `STOPSIGNAL` in the
image: `SIGTERM` [loses the requests](#apache-with-mod_php) in progress. With a signal that nothing handles, a command
that is killed exports no spans, or ends as if it had succeeded.

### Command line scripts

**You set up** the [installation](#installation) except the registration of the bundle, the
[stop signal](#stop-signals) and the two calls below, in a script without Symfony Console or a job that runs in its
own container. **You get** one root span for the process, exported when the process ends.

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
- A fatal error and an uncaught exception give the status ERROR. An exit code gives none, because PHP does not pass
  it on: set the status on `$span` before `exit()` where it matters.
- Spans made in your shutdown functions belong to the process span.
- Without the bundle, `Attr::app()` uses the prefix `unknown_app`.

[Record 0030](docs/decisions/0030-command-line-process-span-and-signals.md) has the reasons and the limits.

## Units of work

A long running process, such as a worker with a loop of its own or a daemon, marks each request, message or job as
a unit of work. If it runs as a console command, [leave it without a root span](#console-commands), or all units
join the trace of the command:

```php
use Keboola\OpenTelemetryBundle\UnitBoundary;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;

while ($job = $queue->next()) {
    $unit = UnitBoundary::begin();
    $span = Globals::tracerProvider()->getTracer('my-app')->spanBuilder('handle job')
        ->setSpanKind(SpanKind::KIND_CONSUMER)
        ->startSpan();
    $scope = $span->activate();
    try {
        $handler->handle($job);
    } finally {
        $scope->detach();
        $span->end();
        $unit->end();
    }
}
```

A unit starts no span. Wrap the work in one, as above, of kind `INTERNAL` or `CONSUMER`: the package does not make a
`CLIENT` span that has no parent, so the calls of `handle()` that no span surrounds make no span
([record 0043](docs/decisions/0043-root-client-spans-not-exported.md)).

`end()`:

- detaches every scope attached since `begin()`, also scopes that other code forgot, so the next unit does not
  continue the trace of this one;
- exports the finished spans;
- ends no span. End your spans before it: a span that is still open stays open;
- never throws. A second call does nothing.

End nested units in the reverse order of their start. Otherwise `end()` can detach scopes of the caller. It logs a
warning when the scope on which the unit began is gone. For the requests of a [RoadRunner](#roadrunner) HTTP worker and
the messages of a [Messenger](#symfony-messenger) worker the package does all this.

## Spans of your code

Trace a unit of work or a step that matters, not a small method in a loop: a span costs about 10 µs plus its export.
There are three ways: [`#[WithSpan]`](#withspan), [`Spans::traceMethod()`](#spanstracemethod) and
[a span that you start yourself](#your-own-span).

### `#[WithSpan]`

For code that you own. It makes a child of the current span, records an exception with the status ERROR and lets it
continue, and needs no setting of the service ([record 0011](docs/decisions/0011-method-tracing.md)):

```php
namespace App;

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

- A span of kind `CLIENT` that nothing surrounds is not made, and the spans inside it start a trace of their own
  ([record 0043](docs/decisions/0043-root-client-spans-not-exported.md)). The same holds for `Spans::traceMethod()`.
  Use `INTERNAL`, `PRODUCER` or `CONSUMER` for your own spans.
- Start the keys with your app name. A bare `#[SpanAttribute]` uses the name of the parameter.
- **Do not mark a parameter that holds a secret.** [Redaction](#redaction) finds URLs and Keboola tokens under any
  key, SQL only under `db.query.text` and `db.statement`, and no password. Only strings, numbers, booleans and arrays
  are recorded, and only for arguments that the call passes. A variadic method records no argument at all, unless an
  interface declares it.
- While `OTEL_PHP_AUTOLOAD_ENABLED` is on, the package turns `opentelemetry.attr_hooks_enabled` on. A service that
  sets up its own tracer provider without that variable turns the switch on in php.ini or with `php_admin_value`.
- To turn the attributes off, set the switch to `Off` in php.ini, with `php_admin_value` (Apache, or an FPM pool) or
  with `php_ini` in the Caddyfile of FrankenPHP, which counts as php.ini. **A `php_value` of `Off` is overridden.**
- Leave the two handler settings of php.ini unset ([environment and php.ini](#environment-and-phpini)): the handlers
  of the package make a marked call that throws end its span.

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

### Your own span

The service `keboola_open_telemetry.tracer` is a tracer whose instrumentation scope is `app_name`. The package makes
it the autowiring service of `TracerInterface`, so a service takes it by its type, also as an optional argument that
was `null` before. A `TracerInterface` that the application defines itself, with a definition, an alias or `#[AsAlias]`,
wins. When another bundle also aliases `TracerInterface`, the bundle registered last wins
([record 0039](docs/decisions/0039-tracer-autowiring-alias.md)). For explicit wiring,
such as `services.yaml`, the id is the constant `Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle::TRACER_SERVICE_ID`:

```yaml
# config/services.yaml
services:
    App\ReportSender:
        arguments:
            $tracer: '@keboola_open_telemetry.tracer'
```

A library that wants a scope of its own takes `TracerProviderInterface` and calls `getTracer()` with its own name.

```php
namespace App;

use Keboola\OpenTelemetryBundle\Naming\Attr;
use Keboola\OpenTelemetryBundle\Naming\SpanName;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\API\Trace\TracerInterface;
use Throwable;

final class ReportSender
{
    private const FORMATS = ['csv', 'pdf'];

    public function __construct(private readonly TracerInterface $tracer)
    {
    }

    public function send(string $reportId): void
    {
        // the span of the request or command belongs to its instrumentation: add attributes, do not rename it
        Span::getCurrent()->setAttribute(Attr::app('report.id'), $reportId);

        $span = $this->tracer->spanBuilder('send report')->startSpan();
        $scope = $span->activate();
        try {
            $format = $this->formatOf($reportId);
            // your own span: rename it once the code knows the value
            $span->updateName(SpanName::known('send report', $format, self::FORMATS));
            $span->setAttribute(Attr::app('report.format'), $format);
            // the work
        } catch (Throwable $e) {
            $span->recordException($e);
            $span->setStatus(StatusCode::STATUS_ERROR);
            throw $e;
        } finally {
            $scope->detach();
            $span->end();
        }
    }

    private function formatOf(string $reportId): string
    {
        return str_starts_with($reportId, 'pdf-') ? 'pdf' : 'html';
    }
}
```

- Never rename a span that an instrumentation or the package made: the request, command, message, HTTP and database
  spans. Add attributes to it ([record 0006](docs/decisions/0006-span-ownership-and-naming.md)).
- Rename your own span only to a value that the code knows (`SpanName::known()`), never to raw input.
- Detach the scope and end the span in `finally`.

The other services of the bundle, for autowiring (a definition of the application with the same id wins):

| Service id | What it is |
|---|---|
| `OpenTelemetry\API\Trace\TracerProviderInterface` | `Globals::tracerProvider()` |
| `OpenTelemetry\Context\Propagation\TextMapPropagatorInterface` | `Globals::propagator()` |
| `keboola_open_telemetry.tracer`, also the alias `OpenTelemetry\API\Trace\TracerInterface` | a tracer whose instrumentation scope is `app_name` |

### Names and attributes

Custom attributes start with the app name, and a span name holds only values that the code knows
([record 0006](docs/decisions/0006-span-ownership-and-naming.md)):

```php
use Keboola\OpenTelemetryBundle\Naming\Attr;
use Keboola\OpenTelemetryBundle\Naming\SpanName;
use OpenTelemetry\API\Trace\Span;

$name = SpanName::known('process', $eventName, ['job.created', 'job.deleted']); // "process job.created" or "process"
Span::getCurrent()->setAttribute(Attr::app('event'), $eventName);            // "my-app.event"
```

`Attr::app()` uses the `app_name` once `KeboolaOpenTelemetryBundle` has booted. Before that, and in a script without
the bundle, it uses the prefix `unknown_app`: it does not throw and does not log, so unit tests of classes built
without a kernel need no setup. In a test, build the expected key with `Attr::app()` and not with a literal, as the
name stays set after a kernel in the same process has booted. The prefix belongs to the code: it is not
`service.name`, as one codebase can run as several services, and not `service.namespace`, the Kubernetes namespace.
The rules for `app_name` are in the [configuration table](#symfony-configuration).

Add attributes to the span of a request, command or message and never rename it. Rename only your own span with
`updateName()`.

## Request spans

The span of a request is named `<method> <path of the route>`, such as `GET /apps/{appId}`, and `http.route` is that
path, as the [HTTP semantic conventions](https://opentelemetry.io/docs/specs/semconv/http/http-spans/#name) ask
([record 0052](docs/decisions/0052-route-path-in-request-span-names.md)). There is nothing to set.

- The paths are written to the build directory when the container is built. Build it with a warmed cache, as for the
  routes of Symfony itself. Outside debug no request loads the routes: without that file the names keep the route name.
  Routes that cannot be loaded then log a warning and do not stop the boot.
- A request that matches no route, such as a 404 or a 405, has the method alone as its name. So does a request whose
  exception no listener turns into a response.
- A route name that the router does not know stays as it is.
- After the termination of a traced request, the request attribute `_route` holds the path and no longer the route
  name. A test with tracing on sees this, also through `assertRouteSame()`.

**Upgrade from 0.7:** request spans and `http.route` held the route name, such as `GET app_show`. Change the
dashboards, alerts and queries that use a route name to the path, such as `GET /apps/{appId}`.

## HTTP client and database spans

**HTTP clients** ([record 0007](docs/decisions/0007-http-client-instrumentation-set.md)):

- Symfony HttpClient: spans and trace headers come with `open-telemetry/opentelemetry-auto-symfony`, which the package
  requires. There is nothing to add.
- Guzzle: spans and trace headers come with `open-telemetry/opentelemetry-auto-guzzle`, which the package requires.
  There is nothing to add.
- Other clients get no span. Composer refuses `open-telemetry/opentelemetry-auto-curl` and
  `open-telemetry/opentelemetry-auto-psr18` next to the package
  ([record 0008](docs/decisions/0008-block-auto-curl.md), [record 0009](docs/decisions/0009-block-auto-psr18.md)).
  It refuses `open-telemetry/symfony-sdk-bundle` too ([record 0010](docs/decisions/0010-no-symfony-sdk-bundle.md)).
- **Every outgoing call inside a span sends `traceparent` and `tracestate`, also to third-party hosts.** There is no allowlist
  ([record 0005](docs/decisions/0005-trace-headers-to-external-hosts.md)).
- The span keeps the path and the query of the URL, without user info and secret query values, and no exception
  message ([redaction](#redaction)).
- **A client span without a parent is not made**, a failed one too: no exporter shows it, and the request has no
  `traceparent`, so the service that is called starts a trace of its own. Wrap the work in a span of kind `INTERNAL`,
  `CONSUMER` or `SERVER` (never `CLIENT`), so that the calls inside it are exported
  ([record 0043](docs/decisions/0043-root-client-spans-not-exported.md)). This also covers a call that a process makes
  outside any span, such as in a console command without a root span or in a shutdown function. With another
  `OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY`, the span is made, `otlp` drops it, and the service that is called
  gets its context, so its trace has no root.
- A service that wants no Guzzle or no PDO spans sets `OTEL_PHP_DISABLED_INSTRUMENTATIONS=guzzle`, `pdo` or
  `guzzle,pdo`. The packages stay installed.

**Databases** ([record 0022](docs/decisions/0022-auto-pdo-picked-auto-doctrine-blocked.md)):

- `open-telemetry/opentelemetry-auto-pdo`, which the package requires, covers PDO, and with it Doctrine DBAL and ORM.
- Composer refuses `open-telemetry/opentelemetry-auto-doctrine` next to the package.
- The span of each execution carries the SQL, with its literals removed. The successful `PDO::prepare` and
  `PDOStatement::fetchAll` spans are dropped (`KBC_OTEL_PDO_DROP_HELPER_SPANS`). A query that has no parent
  span, such as a poll of the Doctrine transport, is dropped too
  ([record 0043](docs/decisions/0043-root-client-spans-not-exported.md)).

## Logs

A log record written inside a span gets the `trace_id` and `span_id` (hex) of that span, also when the span is not
sampled. A record of a [console run](#console-commands) that the package already knows it drops gets none
([record 0044](docs/decisions/0044-console-root-span-starts-at-application-run.md)). The package does this in two steps:

1. A Monolog processor writes the ids into `extra` when the record is created. The package puts it on every logger
   of MonologBundle, so the processor needs no setup. MonologBundle must be enabled, as in every Symfony
   application that uses Monolog. Without it, no record gets the ids. The processor runs before any handler holds the
   record, so buffering handlers, such as `fingers_crossed` and `buffer`, keep the ids of the span in which the
   record was written, also when the buffer is written out later, in another span.
2. A formatter writes them at the root of the JSON line. The package wraps your JSON formatter in it, so you
   change no configuration.

The package wraps every `Monolog\Formatter\JsonFormatter` or subclass of it that a service has through a
`setFormatter()` call, which includes the handlers of MonologBundle. The wrapper is
`Keboola\OpenTelemetryBundle\Log\TraceContextFormatter`. These stay as they are, and their ids stay under `extra`:

- a formatter that is not a `JsonFormatter`, also the default `LineFormatter` of a handler without a formatter;
- a formatter whose output is not a JSON object that ends in a closing brace;
- a handler that is defined inline inside another service definition.

`logs.decorate_json_formatter: false` turns the wrapping off. How the wrapper decides, and what it does to a batch, is
in [record 0003](docs/decisions/0003-replace-logging-bundle.md).

Wrap the formatter yourself in a handler that the package does not reach, or when the wrapping is off:

```php
use Keboola\OpenTelemetryBundle\Log\TraceContextFormatter;
use Monolog\Formatter\JsonFormatter;

$handler->setFormatter(new TraceContextFormatter(new JsonFormatter()));
```

In a service definition:

```yaml
# config/services.yaml
services:
    app.log_formatter:
        class: Keboola\OpenTelemetryBundle\Log\TraceContextFormatter
        arguments: ['@monolog.formatter.json']

# config/packages/monolog.yaml
monolog:
    handlers:
        main:
            type: stream
            path: 'php://stderr'
            formatter: app.log_formatter
```

The package leaves a `TraceContextFormatter` as it is, so the ids are not written twice.

## How it works

When Composer loads the package, it hooks the [RoadRunner worker](#roadrunner) to make each request one unit of
work. This one happens also with `OTEL_SDK_DISABLED=true`.

Unless the environment or php.ini has `OTEL_SDK_DISABLED=true`, it also:

- registers the span suppression strategies of the SDK, if the `tbachert/spi` plugin did not, and its own strategy
  `kbc_spankind` (it falls back to `spankind` if that fails);
- matches the requests that a kernel serves against `OTEL_PHP_EXCLUDED_URLS` and makes no span for a match
  ([RoadRunner](#roadrunner));
- replaces the `otlp` span exporter of the SDK with one that redacts secrets (in the areas of `KBC_OTEL_REDACTION`),
  makes one attempt of at most 3 s in the command line and 200 ms elsewhere, and pauses for 30 s after two failed
  exports in a row;
- makes the `console` and `otlp/stdout` span exporters redact secrets too;
- ends the spans that are still open when the process ends, with the status ERROR after a fatal error;
- uses the wall clock for span times in command line processes;
- gives `#[WithSpan]` handlers of its own and, while tracing is on, turns it on ([spans of your code](#withspan));
- changes the [defaults](#environment-and-phpini) of the SDK.

The spans are exported at the end of each unit of work. Until a unit ends, a worker keeps them, and it exports during
the unit only at 2048 spans.

### Export breaker

After two exports in a row fail, at most two pauses apart, the package skips every export for a pause of 30 seconds
and then lets one export try again ([record 0047](docs/decisions/0047-pause-after-two-failed-exports.md)). The spans of
the skipped exports are dropped. Where APCu is on, the processes of a web server share the pause. Without it, a
collector that does not answer delays every request of a web server by 200 ms. A RoadRunner or Messenger worker keeps
its own pause.

- `KBC_OTEL_EXPORT_BREAKER=off` removes the breaker. Every export then tries the collector, and a collector that does
  not answer costs each unit of work one wait. The transport stays bounded either way, with no retries.
- `KBC_OTEL_EXPORT_BREAKER_PAUSE` is the pause in seconds.

Both are read once, when Composer loads the package, so they work in every run mode, a plain script too
([environment and php.ini](#environment-and-phpini)).

### Redaction

[Record 0027](docs/decisions/0027-redaction-rules.md) has the rules. In short: the URL of a received request and of an
outgoing call keeps its path ([record 0053](docs/decisions/0053-client-spans-keep-the-url-path.md)), a URL in a text is
reduced to its scheme, host and port, SQL literals and the values that databases repeat in errors are removed, spans of
outgoing HTTP calls keep no exception messages, and secret headers, secret query values and Keboola tokens are
replaced: prefixed tokens (`kbc_…`), classic Storage API tokens (digits, a dash, digits, a dash, 40 letters or digits)
and Manage API tokens (digits, a dash, 40 letters or digits). Tokens and URLs in the trace state that a caller sends are
redacted in the export.

`KBC_OTEL_REDACTION` chooses the areas of the rules that apply
([record 0035](docs/decisions/0035-redaction-areas.md)). A deployment that masks some secrets in its collector can
turn those areas off and keep the others:

| Value | Redaction |
|---|---|
| `on` (default) | every area |
| `off` | none: the `otlp`, `console` and `otlp/stdout` span exporters, resource and trace state included, export secrets in URLs, SQL, headers and error messages |
| a comma separated list, such as `sql` or `sql,url` | only the areas of the list |

| Area | What it redacts |
|---|---|
| `url` | URLs: the URL of a received request and of an outgoing call loses its user info, also of a URL inside it, its secret query values and the attribute `url.fragment`, and is replaced as a whole when its host is not valid; any URL in a text, also in the trace state, is reduced to scheme, host and port |
| `error` | the exception message, the status description and the messages of the stack trace of an outgoing HTTP call |
| `header` | secret request and response headers |
| `sql` | SQL literals and comments, bound parameters, and the values that databases repeat in errors |
| `token` | Keboola tokens, in the spans, the resource and the trace state. In the resource keys that hold the name of a build or of a place, which record 0042 lists, classic and Manage tokens are not searched for, as a build tag has their shape ([record 0042](docs/decisions/0042-image-tags-in-resource-attributes-are-no-tokens.md)) |
| `process` | the command and its arguments on the resource |

- Case and spaces around the areas do not count. An unknown value, an unknown area, `on` or `off` inside a list, and
  a list without an area turn every area on and log one warning when the exporter is built. A typo never reduces
  redaction.
- With an area off, its values are texts like others: the areas that are on still apply. With `token` on and `url`
  off, a token in a URL is still replaced.
- `off` and a list log nothing.
- A `.env` line cannot change it. The [canary tests](#check-your-service-for-leaked-secrets) start their processes
  with `on`, whatever the environment and php.ini say.

**What your code puts into a span, and the headers that you tell an instrumentation to record, are your
responsibility.** [Check your service](#check-your-service-for-leaked-secrets) with secrets of its own. What redaction
does not cover is in [Limits](#limits).

## Test that your service exports

The standard test of every service. It answers one question: is the export set up, and does it work in this service
([records 0046](docs/decisions/0046-export-test-case.md) and
[0048](docs/decisions/0048-export-test-bundle-check-log-check-bootstrap.md))? It needs no collector.

```php
use App\Kernel;
use Keboola\OpenTelemetryBundle\Testing\TelemetryExportTestCase;

class TelemetryExportTest extends TelemetryExportTestCase
{
    public function testRequestIsExported(): void
    {
        $this->assertRequestIsExported(Kernel::class, '/health-check');
    }

    public function testCommandIsExported(): void
    {
        $this->assertCommandIsExported();
    }
}
```

Keep the first test in every service with an HTTP API, and the second one in every service that runs commands, such as
cron jobs or migrations.

| Method | What must be true |
|---|---|
| `assertRequestIsExported($kernelClass, $path, $environment, checkLogs: true, bootstrap: null)` | `GET $path` through the kernel answers with a status below 400; the bundle is registered; its `SERVER` span is exported with the status code and continues an incoming `traceparent`; a line that is logged during the request has the trace id |
| `assertCommandIsExported($command, $environment)` | `bin/console $command`, `about` by default, ends with 0 and its span is exported; the bundle boots in that process, in the environment `test` |

- Each check runs a new PHP process in the `test` environment. It gets what `getenv()` shows in your tests, without the
  `OTEL_*` variables, then `.env` and `.env.test`. It does not run `tests/bootstrap.php`. `$environment` adds more.
- When the kernel needs something that your front controller or bootstrap does first, such as a constant, pass the
  request check a PHP file: `bootstrap: 'tests/export-bootstrap.php'`, relative to the project directory or absolute.
  It is loaded after `.env` and before the kernel is created, in a function scope: its plain variables are lost.
- Use a path that needs no credentials, such as the health check.
- The log check writes a line of level `error` to the `logger` service. In the `test` environment, the bundle makes it
  reachable for that; another environment name needs `framework.test`. A JSON and a text formatter both pass, when the line goes to
  `php://stdout` or `php://stderr`. Pass `checkLogs: false` when the tests of your service log elsewhere.
- Run PHPUnit in the image that has the PHP extensions of the service.

**Limit: it tests the code, not the environment of your stacks.** The test turns the SDK on and sets the endpoint
itself, so it passes also when a deployment does not set `OTEL_PHP_AUTOLOAD_ENABLED` or cannot reach its collector. It
runs in the `test` environment, so it does not see what only `prod` configures, nor `OTEL_*` variables or
`KBC_OTEL_TRACE_CLI` that the Dockerfile sets. It runs no web server and no RoadRunner worker: test in your own suite
that your runner calls `terminate()`. It does not look for secrets: see the next section.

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
            ['bin/console', 'app:import', '--webhook=https://example.com/hooks?token=' . $webhook],
            ['DATABASE_PASSWORD' => $password, 'APP_ENV' => 'test'],
        );

        // the import fails on purpose: errors repeat what they got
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
| `stopCanaryReceiver()` | runs after each test, and forgets the canaries, the logs and what arrived; call it to start over inside a test |

- `$knownLeaks` maps the label of a canary to the reason why it may leave, such as a limit of
  [record 0027](docs/decisions/0027-redaction-rules.md). Such a canary **must** be found, so the list stays true.
- Put canaries where your service has secrets: URLs and headers of the calls that it makes and receives, SQL, error
  messages, messages of queues. Make the code fail too, because errors repeat what they got.
- Always assert the exit code and the names of the spans that you expect: a killed process can export only a part.
- A secret in a call that no span surrounds is not exported, so a canary there proves nothing: the same call inside a
  request or a command span would export it. Run the code inside a span, and assert the name of the client span that
  carries the canary.
- Stop a server, or wait for its export, before you assert, and pass its log to `collectLog()`, or a failed export
  of the server is not seen. Do not give it other `OTEL_*` settings.
- The secret is not found when it is encoded another way, such as base64, or cut short.
- Your test suite needs PHPUnit, and the process the extension `opentelemetry`. Tested with PHPUnit 10.5, 11.5 and 12.5.

## Turn it off

| To | Set | What stays |
|---|---|---|
| Stop tracing in a deployment | `OTEL_PHP_AUTOLOAD_ENABLED` unset or `false` | The bundle and its services, with tracers that do nothing. No span is exported, log records get no ids, and `#[WithSpan]` is off. |
| Make and export no span while `OTEL_PHP_AUTOLOAD_ENABLED` stays on | `OTEL_SDK_DISABLED=true` | The instrumentations and the propagators. An incoming trace context is still read: log records get the trace id and span id of the caller, and outgoing calls pass its context on. Set in the environment or php.ini, the package also sets no defaults and replaces no exporter, so the propagators are those of the SDK, `tracecontext,baggage`; the [RoadRunner](#roadrunner) hook still detaches the scopes of each request. Set only in `.env`, the package has done its setup already. |
| Turn off one part | `messenger.enabled`, `messenger.propagation`, `logs.processor`, `logs.decorate_json_formatter` or `KBC_OTEL_TRACE_CLI=off` | Everything else. |

Removing the bundle from `config/bundles.php` removes the services, listeners and log processor. The SDK layer stays,
because Composer loads it with the package. Removing the package with Composer removes all of it.

## Limits

- **FrankenPHP worker mode** is not supported and not tested ([FrankenPHP](#frankenphp)).
- **Redaction** does not cover, among others: secrets in the path of a received request or an outgoing call, such as a
  webhook URL, or under a query key that is not listed, such as `upload_id`
  ([record 0053](docs/decisions/0053-client-spans-keep-the-url-path.md)); secrets in exception text that are not URLs
  or tokens, such as the response body excerpt of a Guzzle exception on the server or consumer span that the exception
  reaches; secrets that are not URLs or tokens in span names, span attributes of your code, the values of other
  recorded headers, the `User-Agent` header and the trace state; mail addresses in errors of mailers; database errors
  other than those listed in [record 0027](docs/decisions/0027-redaction-rules.md), and statements that are not SQL;
  logs, metrics, and span exporters other than `otlp`, `console` and `otlp/stdout`.
- **RoadRunner:** a worker class that implements only `PSR7WorkerInterface` and does not use the HTTP worker of
  RoadRunner, and workers of other RoadRunner plugins, such as jobs or gRPC, get no unit of work: use a
  [unit of work](#units-of-work) there. A request that ends with the process, for example by `SIGKILL`, by `exec_ttl` or
  after the grace period of a stopped server, loses its spans.
- **Messenger** (details in [record 0019](docs/decisions/0019-messenger-trace-context-in-headers.md)
  and [record 0031](docs/decisions/0031-messenger-unit-per-message.md)):
  - A transport that sends only the body of a message drops the headers: every message starts a new trace. Nothing
    warns about it.
  - A serializer of your own is wrapped too. A result without a string `body`, or with `headers` that are no array, is
    left alone.
  - **SQS FIFO queue with Symfony 6.4 or 7.4:** without a deduplication id of your own, the transport makes one from
    the body and the headers, so with the headers of the package identical messages are not deduplicated. Add an
    `AmazonSqsFifoStamp` with a deduplication id, or set `messenger.propagation: false`, which turns the link off for
    all transports.
  - **SQS** allows 10 message attributes, and each header of a message is one.
  - **A `sync://` message sent from inside the handler of a message that a worker consumes** has no `CONSUME` span
    of its own: the span suppression hides a CONSUMER span inside another one. It shows as a `SEND` span inside the
    outer `CONSUME` span, and its work stays visible there ([record 0041](docs/decisions/0041-messenger-consume-span-messaging-attributes.md)).
  - **`--concurrency` above 1** (Symfony 8.2): the handlers run in child processes. Messages are not linked there, and
    spans are not exported after each message.
  - **Polls:** no root client span of a worker is exported ([record 0043](docs/decisions/0043-root-client-spans-not-exported.md)).
    That is the latency and the count of the polls, failed ones too, the poll queries of the Doctrine transport, the
    acknowledgement of a message without a trace context, and the acknowledgement of a batched message that a flush
    outside a message settles (an idle run, after 30 s, at stop).
  - **Batch handlers:** a retry stays in the trace of its message. The spans of the work on a batch, and the
    acknowledgements of its messages, belong to one trace at most, that of the message that filled the batch.
- **Console commands and scripts:** a command or script that is killed, or that a signal that nothing handles stops,
  exports no spans. A script that is blocked in a read, such as `fgets(STDIN)`, does not react to a signal and loses its
  spans. A shutdown function that throws, calls `exit()` or ends in a fatal error stops the export: all spans of the
  process are lost.

## Troubleshooting

### No span arrives

Check in this order:

1. `OTEL_PHP_AUTOLOAD_ENABLED=true` is in the environment of the PHP process or in php.ini. It is not in `.env`.
   Under PHP-FPM, the pool keeps `clear_env = no`.
2. `OTEL_SDK_DISABLED` is not `true`, and the URL does not match `OTEL_PHP_EXCLUDED_URLS`.
3. The command has a root span: see `KBC_OTEL_TRACE_CLI` and `console.untraced_commands`. A process that a Composer
   script starts has no SDK, because the SDK does not start while `COMPOSER_DEV_MODE=1`.
4. The collector answers. After two failed exports, the package skips exports for 30 s
   ([export breaker](#export-breaker)).
5. A call that no span surrounds is not made: a `CLIENT` span without a parent, such as a call in a daemon loop or a
   command without a root span. Wrap the work in a span of kind `INTERNAL` or `CONSUMER`
   ([record 0043](docs/decisions/0043-root-client-spans-not-exported.md)).
6. To see the spans without a collector, set `OTEL_TRACES_EXPORTER=console`. It shows every span that is made, which
   is not a call that no span surrounds (item 5).

### An attribute starts with `unknown_app.`

The attribute was named before `KeboolaOpenTelemetryBundle` booted: in `boot()` of a bundle that is listed before it
in `config/bundles.php`, or in a script without the bundle. Call `Attr::app()` where you set the attribute, or list
the bundle earlier.

### Where the warnings go

The SDK and the package write their warnings with the logger of OpenTelemetry, not with Monolog. They are not in the
JSON logs of the service. By default they go to PHP `error_log()`: to standard error in a command without an
`error_log` setting, otherwise to the error log of the web server. To see them in the container log, set
`OTEL_PHP_LOG_DESTINATION=stderr`.

The warnings about the build come when the container is built, such as in `cache:clear` of the image build. They
cover a missing `protobuf` and `#[WithSpan]` turned off in php.ini.

### Errors of the build

- `There is no extension able to load the configuration for "keboola_open_telemetry"`: a file
  `config/packages/keboola_open_telemetry.yaml` exists, and the bundle is not registered yet. Do the
  [installation](#installation) in its order.
- `keboola_open_telemetry.app_name has no value`: the container has neither the `app_name` parameter nor the setting.
- `keboola_open_telemetry.<setting> is read when the container is built`: a setting uses `%env()%`. Write the value.
- A container that was cached before you added the bundle does not have its services: clear `var/cache`.

## Public API

What follows is public. Every other class of the package is marked `@internal`.

- the classes `UnitBoundary`, `Process\ProcessSpan`, `Process\SignalExit`, `Tracing\Spans`, `Naming\Attr`,
  `Naming\SpanName`, `Log\TraceContextFormatter`, `Testing\TelemetryExportTestCase`,
  `Testing\SeededCanaryTestCase` and `Testing\PhpRun`, and the bundle class `KeboolaOpenTelemetryBundle`;
- the keys of the [Symfony configuration](#symfony-configuration) and the [service ids](#your-own-span) of the bundle;
- the names of the [environment variables and php.ini settings](#environment-and-phpini) of the package, `KBC_OTEL_*`.

## Design decisions

Every design decision, with its reasons, is a record in [`docs/decisions/`](docs/decisions/).

## Development

See [`AGENTS.md`](AGENTS.md): the commands for the Docker image, the tests and the checks.

## License

MIT licensed, see [LICENSE](./LICENSE) file.

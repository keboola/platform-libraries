# Keboola OpenTelemetry Bundle

One shared OpenTelemetry package for the PHP services of Keboola: Apache/mod_php, RoadRunner, Symfony Messenger
consumers, and cron or console commands.

## Status

**0.x, in development. Do not use it in a service yet.**

- Built: the SDK layer, which sets up the SDK when Composer loads the package. See [What it does](#what-it-does).
- Built in the Symfony bundle: the trace ids in logs. The other settings below are validated, but have no effect.
- Built: the [RoadRunner runtime](#roadrunner), which exports after each request, and the
  [unit of work](#units-of-work) for your own worker loop.
- **Not built: the flush after each Symfony Messenger message.** The package exports at the end of a unit of work,
  so a consumer exports only after 2048 spans and when it ends.

## Design decisions

Every design decision, with its reasons, is a record in [`docs/decisions/`](docs/decisions/).

## Requirements

- PHP 8.2 or newer
- Symfony 6.4, 7.4 or 8
- Monolog 3.9 or newer
- The PHP extension `opentelemetry`. The package cannot be installed without it
  ([record 0026](docs/decisions/0026-auto-symfony-picked.md)).
- A PSR-18 HTTP client that the SDK can configure, such as Guzzle or Symfony HttpClient. With another one, the
  export timeout is not applied.
- Recommended PHP extensions: `protobuf` (makes the export much cheaper), `apcu` (mod_php and FrankenPHP: shares the
  pause of the export between requests), `pcntl` (commands).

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

4. In the deployment, tell the SDK to run, where to send the data and who the service is:

    ```
    OTEL_PHP_AUTOLOAD_ENABLED=true
    OTEL_EXPORTER_OTLP_ENDPOINT=http://collector.example:4318
    OTEL_SERVICE_NAME=my-app
    ```

    The package cannot have a default for these. It needs no other `OTEL_*` setting.

## What it does

When Composer loads the package, and unless `OTEL_SDK_DISABLED=true`, it:

- registers the span suppression strategies of the SDK, if the `tbachert/spi` plugin did not;
- replaces the `otlp` span exporter of the SDK with one that redacts secrets, makes one attempt of at most 200 ms,
  and pauses for 30 s after a failed export;
- makes the `console` and `otlp/stdout` span exporters redact secrets too;
- ends the spans that are still open when the process ends, with the status ERROR after a fatal error;
- uses the wall clock for span times in command line processes;
- changes the defaults below.

### Defaults

The environment and php.ini override each of them. **Leave them unset**, in deployment templates too: a value set
there hides the default of the package ([record 0028](docs/decisions/0028-package-owns-its-otel-defaults.md)).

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
| `KEBOOLA_OTEL_PDO_DROP_HELPER_SPANS` | `true` |

`KEBOOLA_OTEL_PDO_DROP_HELPER_SPANS` drops the successful `PDO::prepare` and `PDOStatement::fetchAll` spans before
export ([record 0023](docs/decisions/0023-drop-successful-pdo-helper-spans.md)).

**Not supported:** the transaction span of the SDK (`OTEL_PHP_TRANSACTION_SPAN_ENABLED`,
`OTEL_PHP_TRANSACTION_SPAN_ENABLED_CLI` and the deprecated `OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN`) and
`OTEL_CONFIG_FILE`. With them, spans can be exported **without redaction**. The package logs a warning.

### Redaction

[Record 0027](docs/decisions/0027-redaction-rules.md) has the rules. In short: URLs are reduced to their scheme,
host and port (the URL of a received request keeps its path), SQL literals and the values that databases repeat in
errors are removed, spans of outgoing HTTP calls keep no exception messages, and secret headers, secret query values
and Keboola tokens are replaced.

**Not covered**, among others:

- secrets in exception text that are not URLs or tokens, such as the response body excerpt of a Guzzle exception on
  the server or consumer span that the exception reaches;
- mail addresses in errors of mailers;
- database errors other than those listed in the record, and statements that are not SQL;
- logs, metrics, and span exporters other than `otlp`, `console` and `otlp/stdout`.

## RoadRunner

The package has the Symfony runtime and runner for RoadRunner. It handles each request as one
[unit of work](#units-of-work), which ends after `kernel.terminate`: the response is sent first, then the spans of
the request are exported ([record 0018](docs/decisions/0018-roadrunner-runtime-and-unit-boundary.md)).

1. Require what the runtime uses:

    ```bash
    composer require spiral/roadrunner-http:^4.0 nyholm/psr7 symfony/psr-http-message-bridge symfony/runtime
    ```

    The runtime supports `spiral/roadrunner-http` 4.0 or newer; older majors are not tested. The higher minimum
    versions in `require-dev` are for the tests of the package only, not requirements of a service.

2. Select the runtime in `.rr.yaml`. The front controller of `symfony/runtime` stays as it is.

    ```yaml
    server:
        env:
            - APP_RUNTIME: Keboola\OpenTelemetryBundle\RoadRunner\Runtime
    ```

3. Delete your own runtime and runner. If your code compares `APP_RUNTIME` with the class of your runtime, for
   example to choose a log handler, compare it with the class above.

A request that ends with the process, for example by `SIGKILL`, by `exec_ttl` or after the grace period of a
stopped server, loses its spans.

An export takes place between two requests of a worker, so the next request of that worker can wait for it. With a
collector that does not answer, a worker waits 200 ms once in 30 s.

## Units of work

A long running process, such as a worker with a loop of its own, marks each request, message or job as a unit of
work:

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

End nested units in the reverse order of their start. The RoadRunner runtime does all this for requests.

## Configuration

The defaults are shown. Only `app_name` is required. All settings are validated, but only `logs` has an effect
yet.

```yaml
# config/packages/keboola_open_telemetry.yaml
keboola_open_telemetry:
    app_name: ~                     # required, e.g. "my-app"; the prefix of custom attributes
    console:
        enabled: true
        untraced_commands: []       # long-running commands of the service
    messenger:
        enabled: true               # flush and scope reset per message
        propagation: true           # link consumer spans to the producer trace
    logs:
        processor: true             # trace ids in log records
        swap_json_formatter: true   # trace ids at the root of the JSON line
```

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
- a formatter that is not a service reference, for example one that a handler creates itself.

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

## Development

The library has its own Docker images, because it needs the `opentelemetry` extension.

```bash
docker compose run --rm dev-opentelemetry-bundle bash -c 'composer install && composer ci'           # PHP 8.2
docker compose run --rm dev-opentelemetry-bundle-php84 bash -c 'composer install && composer ci'     # PHP 8.4
docker compose run --rm dev-opentelemetry-bundle-integration \
    bash -c 'composer install && composer tests-integration'
```

No environment variables are needed.

## License

MIT licensed, see [LICENSE](./LICENSE) file.

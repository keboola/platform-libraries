# Keboola OpenTelemetry Bundle

One shared OpenTelemetry package for the PHP services of Keboola: Apache/mod_php, RoadRunner, Symfony Messenger
consumers, and cron or console commands.

## Status

**0.x, in development. Do not use it in a service yet.**

The package currently holds the bundle class, its configuration, the trace ids in logs and the design decisions.
It does not trace or export anything yet.

## Design decisions

Every design decision, with its reasons, is a record in [`docs/decisions/`](docs/decisions/).

## Requirements

- PHP 8.2 or newer
- Symfony 6.4, 7.4 or 8
- Monolog 3.9 or newer
- The PHP extension `opentelemetry`. The package cannot be installed without it
  ([record 0026](docs/decisions/0026-auto-symfony-picked.md)).

## Installation

```bash
composer require keboola/opentelemetry-bundle
```

Allow the Composer plugin `tbachert/spi` and turn off `php-http/discovery`:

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

Register the bundle in `config/bundles.php`:

```php
Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle::class => ['all' => true],
```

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

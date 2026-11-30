# Keboola OpenTelemetry Bundle

One shared OpenTelemetry package for the PHP services of Keboola: Apache/mod_php, RoadRunner, Symfony Messenger
consumers, and cron or console commands.

## Status

**0.x, in development. Do not use it in a service yet.**

The package currently holds the bundle class, its configuration and the design decisions. It does not trace,
export or log anything yet.

## Design decisions

Every design decision, with its reasons, is a record in [`docs/decisions/`](docs/decisions/).

## Requirements

- PHP 8.2 or newer
- Symfony 6.4, 7.4 or 8
- Monolog 3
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

The defaults are shown. Only `app_name` is required. The settings are validated, but have no effect yet.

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

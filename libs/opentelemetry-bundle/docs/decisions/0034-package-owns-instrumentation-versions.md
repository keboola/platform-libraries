# 0034. The package requires the Guzzle and PDO instrumentations

## Context

`opentelemetry-auto-guzzle` and `opentelemetry-auto-pdo` were Composer suggestions ([record 0007](0007-http-client-instrumentation-set.md),
[record 0022](0022-auto-pdo-picked-auto-doctrine-blocked.md)). Each service had to require them with a version, next to
`open-telemetry/api`, and to add an HTTP client with PSR-17 factories for the export. The redaction rules, the filter of
the PDO helper spans and the settings of [record 0028](0028-package-owns-its-otel-defaults.md) are written and tested
against one version of each instrumentation. A service could install another one, or none.

## Decision

The package requires `open-telemetry/opentelemetry-auto-guzzle` (`^1.5`) and `open-telemetry/opentelemetry-auto-pdo`
(`^0.6`), as it already requires `open-telemetry/api` and `opentelemetry-auto-symfony`. A service requires only
`keboola/opentelemetry-bundle`. A service that wants no Guzzle or no PDO spans sets
`OTEL_PHP_DISABLED_INSTRUMENTATIONS` (`guzzle`, `pdo`).

The build warnings that this makes impossible are removed: Guzzle without its instrumentation, no PSR-17 factories and
no PSR-18 client. The warnings about `protobuf` and about `#[WithSpan]` stay.

## Why

- One update path. A change of a version is one release of the package, not one change in every service.
- The tested version is the installed version. The `0.x` line of `auto-pdo` can change in a minor release, and the
  `^0.6` constraint keeps the package on the line that its tests cover. The package raises it deliberately.
- The export always has an HTTP client and PSR-17 factories, because `auto-guzzle` requires `guzzlehttp/guzzle`, which
  requires `guzzlehttp/psr7`. Checked with `php-http/discovery` in a project that requires only the package
  (PHP 8.2, `auto-guzzle` 1.5.1, `auto-pdo` 0.6.0, `guzzlehttp/guzzle` 7.17): factories are `GuzzleHttp\Psr7\HttpFactory`,
  and the client of the SDK is `GuzzleHttp\Client`. With `symfony/http-client` and `nyholm/psr7` added, the factories
  come from `nyholm/psr7`, the PSR-18 discovery of `php-http/discovery` finds the Symfony client, and the discovery of
  the SDK, which the export uses, still finds `GuzzleHttp\Client`. So the setup step for an HTTP pair is not needed, and
  its warnings can no longer be reached by an installation through Composer.
- A project that requires only the package exports spans, and has the Guzzle and PDO spans, redacted and filtered
  (`InstalledPackageTest`).
- `OTEL_PHP_DISABLED_INSTRUMENTATIONS=guzzle` removes the Guzzle span and its trace headers. It was checked for Guzzle
  with the console exporter; the `pdo` name comes from the `NAME` constant of the instrumentation and was not run.

## Cost

- Guzzle (with its promises and PSR-7 packages) is installed in a service that does not use it.
- `ext-pdo` is needed to install the package.
- Both hooks are registered in every process, also when the service makes no HTTP calls or has no database.

## Alternatives rejected

- **Keep them as suggestions:** every service chooses the versions, and the tests of the package cover only one.
- **Require only `auto-guzzle`:** the PDO spans have the same problem, and a service with a database then needs a step
  that the others do not.
- **Keep the warnings as a guard:** an installation through Composer cannot reach them. A project that removes the
  packages with `replace` can, and it has left the supported setup.

## Date

2026-12-03

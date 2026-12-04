# 0039. `TracerInterface` autowires to the tracer of the app

## Context

The service `keboola_open_telemetry.tracer` is a tracer whose instrumentation scope is `app_name`. It had no autowiring
alias, so a service had to take it by its id, written as a string (`#[Autowire(service: '…')]` or `services.yaml`).
The id is part of the public interface of the package, and a service that mistypes it fails only when the container is
built. An application has one tracer of its own, while it can have many loggers.

## Decision

- The class `Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle` has the public constant `TRACER_SERVICE_ID`, the
  id `keboola_open_telemetry.tracer`. The package uses the constant wherever it refers to the id.
- The package registers one autowiring alias: `OpenTelemetry\API\Trace\TracerInterface` points to the tracer of the
  app. It is an alias by type only. There is no alias by the name of an argument, such as `TracerInterface $appTracer`.
- A service whose constructor has `TracerInterface $anything` gets the tracer of the app.
- A definition or an alias for `TracerInterface` that the application makes itself wins over the one of the package.
  A test proves it for both.
- A library that wants a scope of its own takes `TracerProviderInterface` and calls `getTracer()` with its own name.

## Why

- A typed argument needs no string, so nothing is mistyped, and the code does not depend on the name of an id.
- The scope of a tracer says whose spans these are. The spans of a service are `app_name`, so that is the tracer to
  inject by type. A library has a name of its own, which it gives to `getTracer()`.
- The scope of the tracer is the same `app_name` that record [0006](0006-span-ownership-and-naming.md) uses as the
  prefix of custom attributes, so the spans and the attributes of a service carry one name. The default tracer makes
  that scope the easy one.
- The application wins, as it does for the other services of the package, so an application that wires its own tracer
  changes nothing.

Limits:

- **An optional argument changes.** A service with `?TracerInterface $tracer = null` (or `?TracerInterface $tracer`)
  got `null`, as no service had that type. It now gets the tracer of the app. A library that uses a scope of its own
  when it gets `null` then writes its spans under `app_name`. Such a library takes `TracerProviderInterface`, or the
  application wires its argument explicitly.
- **Another bundle with the same alias:** the bundle that is registered last wins, whichever it is. The application
  resolves that with an alias or a definition of its own for `TracerInterface`, or with `#[AsAlias]` on a class: these
  win over every bundle.
- A service that needs another scope for its type must not use `TracerInterface`: it takes the provider.

## Alternatives rejected

- **No alias, id only:** a string in each service, and a failure at build time for a typo.
- **An alias by the name of an argument (`TracerInterface $appTracer`):** each service would have to know the name, and
  it is only a longer way to write the id.
- **A tracer per library from the alias:** the alias gives the scope of the app. A scope of a library is not the
  scope of the app.

## Date

2026-12-04

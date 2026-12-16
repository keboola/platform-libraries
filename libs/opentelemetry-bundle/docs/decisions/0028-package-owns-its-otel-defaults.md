# 0028. The package owns its OpenTelemetry defaults

## Context

The package behaves as designed only with several OpenTelemetry settings that differ from the defaults of the SDK.
If each service or its deployment sets them, they drift apart, and a change of behaviour means a change in every
one of them.

## Decision

The package sets the defaults itself. A service has to set none of them. The environment and php.ini override
each, as a way out for one service.

| Setting | Default of the package | Why |
|---|---|---|
| `OTEL_PROPAGATORS` | `tracecontext` | record [0004](0004-w3c-tracecontext-only.md) |
| `OTEL_TRACES_SAMPLER` | `always_on` | sampling is decided after the export, where the whole trace is known, so every span has to leave the service. With the SDK default, `parentbased_always_on`, a caller that did not sample a trace would hide the work of the service |
| `OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY` | `kbc_spankind` | no server, producer or consumer span inside one of the same kind (record [0051](0051-nested-client-spans-are-exported.md)), and no client span without a parent (record [0043](0043-root-client-spans-not-exported.md)); `spankind` when the package cannot register its strategy |
| `OTEL_BSP_SCHEDULE_DELAY` | `600000` | export at the end of a unit of work, record [0012](0012-export-at-unit-end-with-circuit-breaker.md) |
| `OTEL_BSP_MAX_QUEUE_SIZE`, `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` | `2048` | the same |
| `OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` | 3 s in the command line, 200 ms elsewhere, for traces | record [0047](0047-pause-after-two-failed-exports.md) |
| `OTEL_METRICS_EXPORTER` | `none` | the package handles traces only. The exporters of the SDK wait up to 10 s, retry, and do not redact |
| `OTEL_LOGS_EXPORTER` | `none` | the same; services write their logs elsewhere |
| `OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS` | `true` | records [0022](0022-auto-pdo-picked-auto-doctrine-blocked.md) and [0023](0023-drop-successful-pdo-helper-spans.md) |
| `KBC_OTEL_PDO_DROP_HELPER_SPANS` | `true` | record 0023 |
| `KBC_OTEL_TRACE_CLI` | unset: the list `console.untraced_commands` decides | record [0017](0017-console-root-spans.md) |
| `KBC_OTEL_REDACTION` | `on` | record [0027](0027-redaction-rules.md). Off is for local debugging only; record [0035](0035-redaction-areas.md) replaces that |
| `KBC_OTEL_EXPORT_BREAKER` | `on` | record 0012 |
| `KBC_OTEL_EXPORT_BREAKER_PAUSE` | `30` seconds | record 0012 |

- **SDK-layer switches are read once, when Composer loads the package:** `KBC_OTEL_REDACTION`,
  `KBC_OTEL_EXPORT_BREAKER` and `KBC_OTEL_EXPORT_BREAKER_PAUSE`. A `.env` file and `putenv()` that come later do not
  count. The SDK builds its exporter on first use, after Symfony Dotenv has filled `$_SERVER`, which its environment
  resolver reads. Read at that time, a `.env` line could turn redaction off in a deployment, and a canary test, which
  starts its processes with the real environment, would still pass. `KBC_OTEL_PDO_DROP_HELPER_SPANS` is read at each
  export, and only by the `otlp` span exporter.
- `KBC_OTEL_EXPORT_BREAKER_PAUSE` is a whole number from 1 to 86400. Another value, `0` included, gives a warning
  and the default. A number too large for the arithmetic of the breaker would otherwise stop tracing.
- The switches of the package are named `KBC_OTEL_*`. They accept `true`/`false`, `on`/`off`, `1`/`0` and `yes`/`no`, in
  any case, with or without spaces around. Another value gives a warning, once for each process or each request, and the
  default. An empty value counts as unset; one in php.ini, which is what an unquoted `off` becomes there, gives a
  warning too. One class parses them all. The `OTEL_*` settings keep the parser of the SDK, which accepts `true` and
  `false` only, as the instrumentations read them with it.
- The resolver of the SDK for php.ini returns an empty value for `0` (sdk 1.17.0 and 1.18.0), and the SDK throws on
  it. The package then reads its switch from php.ini itself.
- The timeout is applied by the transport of the package. The other values are given to the SDK by a configuration
  resolver that the package adds behind those of the SDK. A value is used only while neither the environment nor
  php.ini has one, **at the time the setting is read**. So a value that a framework loads from a file such as `.env`
  after Composer still wins.
- The SDK finds its suppression strategies through the Composer plugin `tbachert/spi`. The package registers the
  three classes of the SDK for them itself, which changes nothing when the plugin did, and its own strategy
  `kbc_spankind` (record 0043). A service does not have to allow the plugin. If the registration fails, the package
  logs a warning, and when the strategy of the package fails the default is `spankind`.
- The package writes nothing to the environment.
- With `OTEL_SDK_DISABLED=true` the package changes nothing, except that it still ends the units of work of a
  RoadRunner worker (record [0018](0018-roadrunner-unit-per-request.md)).

What the package cannot set, so the deployment or the service has to:

| What | Why not |
|---|---|
| `OTEL_PHP_AUTOLOAD_ENABLED=true` | the SDK reads it while Composer loads it, before the package. It is the switch that turns tracing on |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, excluded URLs | they say who the service is and where it runs |
| PHP extensions, the instrumentation packages | they belong to the image and to the root `composer.json` |

A deployment that sets one of the defaults of the first table overrides the package without notice. Deployment
templates should not set them. The exceptions are `KBC_OTEL_TRACE_CLI`, which says what a deployment runs (it forces
tracing of every command on, or of none), and the breaker settings, as a way out for one deployment.
`KBC_OTEL_REDACTION=off` belongs in no deployment at all; record [0035](0035-redaction-areas.md) replaces that.

## Why

- One place to change the behaviour: a new version of the package.
- Each default of the first table is tested with nothing set and with an override (sdk 1.18.0, auto-pdo 0.6.0,
  PHP 8.2 and 8.4), all but the timeout in a real process in which only the endpoint and the autoload switch are
  set. The package installed as a dependency was tested with the `tbachert/spi` plugin on, off and not listed in
  `allow-plugins` (Composer 2.11): the redaction and all defaults work in each, `spankind` included (the strategy of record 0043 is registered by the package itself, not by the plugin). Without the
  registration of the package, a client span inside a client span was recorded when the plugin did not run.
- A smaller queue size from the environment also limits the batch size: the SDK lowers it and logs a warning.

Costs:

- The resolver and the registration use classes of the SDK that are internal. The tests of the package fail if
  they change.
- `Configuration::has()` of the SDK reports these settings as set.
- Code that reads the environment directly does not see the defaults.

## Alternatives rejected

- **The parser of the SDK for the switches of the package:** it reads `on` and `1` as false, so a switch that is on
  by default would turn off for them.
- **Defaults in deployment templates:** every deployment has to carry them, and a change means a change of each.
- **Settings per service:** the same, and each service can forget one.
- **Writing the values into the environment while the package loads:** a value from a `.env` file would no longer
  win, and child processes would inherit settings meant for this one.
- **Calling the autoloader of the SDK a second time, to turn tracing on by installing the package:** a service
  without a collector would start to export.

## Date

2026-12-01

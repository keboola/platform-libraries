# 0006. Span ownership and naming; application name as attribute prefix

## Context

A queue often carries many kinds of messages, so a `{operation} {destination}` span name says little. Contrib
auto-symfony names Messenger spans by message class. A service may wrap every event in one class and route it by
a field.

## Decision

1. Never rename a span that contrib or another library owns. Only add attributes to it. The one exception: the
   server span of a request is named by the path of its route, not by the route name
   ([record 0052](0052-route-path-in-request-span-names.md)).
2. When a name per kind is wanted, create our own span at the level where the kind selects the code path.
3. Only known values become span names: set the name after the lookup, never from raw input.
4. Custom attributes use the application name (`app_name`) as the prefix, never a semantic-convention namespace.
   The container build checks `app_name` against the namespaces of the installed `open-telemetry/sem-conv`.

How the check reads the namespaces:

- They are the first parts, up to the first dot, of the attribute names that the constants of these classes hold:
  `Attributes\*`, `Incubating\Attributes\*`, `TraceAttributes` and `ResourceAttributes`. Constants for the URL of
  the schema and for the values of enumerated attributes (`*_VALUE_*`) are left out. Metric names are not read.
- `app_name` has to match `^[a-z][a-z0-9_.-]*$`, such as `my-app`. A name with a capital letter is rejected and
  not lowercased, so the keys of the attributes hold the name exactly as it is written. Semantic-convention names are
  lowercase, and backends compare keys with regard to case.
- The first part of `app_name` is compared, so `http.my-app` is rejected and `example.http` is accepted.
- The checks apply to the resolved name, wherever it comes from. They run when the container is built.
- A build fails when no namespace can be read.

The naming helpers `Attr::app()` and `SpanName::known()` follow rules 3 and 4. Before `KeboolaOpenTelemetryBundle`
has booted `Attr::app()` uses a fixed fallback prefix ([record 0033](0033-attr-app-fallback-prefix.md)).

`app_name` defaults to the container parameter `%app_name%`, the convention of
[`keboola/api-bundle`](https://github.com/keboola/api-bundle), so an application that defines the parameter sets
nothing. `app_name` in the bundle configuration wins over it, and the build fails when neither is set. The prefix
belongs to the code, so it is not taken from `service.name`, as one codebase runs as several services, such as an API
and a consumer, and not from `service.namespace`, which holds the Kubernetes namespace.

A parameter that holds an environment variable is resolved when the container is built, as `keboola/api-bundle` does.
The compiled container keeps the value: a container compiled in the image build bakes it in, and another value at run
time has no effect. The build fails, with a message that names the variable, when neither the variable nor a default of
it is set. In the bundle configuration an environment variable is rejected, also one that comes through a parameter
written there, such as `%app_name%`.

## Why

- A renamed contrib span depends on the order of hooks and changes under dashboards without notice.
- Span names must have few distinct values. A name taken from raw input has no bound.
- For attributes that are used only inside the organisation, and where no own process prevents name clashes, the
  semantic conventions recommend the application name as the prefix. For names that may be used outside the company
  they recommend a reverse domain name instead. They advise against a semantic-convention namespace as the prefix:
  [naming](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/general/naming.md#recommendations-for-application-developers).
- Reading the namespaces from the installed package follows updates of the conventions without manual upkeep.
- The check gave the same 83 namespaces with `open-telemetry/sem-conv` 1.45.0 and 1.45.1, the oldest and the newest
  allowed version on 2026-11-30.

Limits:

- 50 of the 83 namespaces, such as `app`, `cloud` and `k8s`, are only in `TraceAttributes` and `ResourceAttributes`.
  The package marks both as archived (schema 1.32.0). A release without them would shrink the check, and the tests
  of the library would fail.
- The PHP package does not hold the whole attribute registry, so a namespace can be missing. Against the model of
  [semantic-conventions v1.45.0](https://github.com/open-telemetry/semantic-conventions/tree/v1.45.0/model),
  deprecated files included, the check reads 83 of 93 namespaces. It misses `dotnet`, `hw`, `nfs`, `nodejs`,
  `onc_rpc`, `openshift`, `pprof` and `profile`, and `mcp` and `openai`, which only deprecated files hold. No list of
  them is kept by hand.
- A new version of the package can add a namespace that an application already uses. Its next build then fails.

## Alternatives rejected

- **A required `app_name` in the bundle configuration:** an application that also uses `keboola/api-bundle` would
  have to name itself for each bundle.
- **Rejecting a parameter that holds an environment variable:** no value could be baked into the container, but an
  application that names itself this way, and works with `keboola/api-bundle`, would have to configure this bundle.
- **Reading the variable at run time:** a name that fails the checks would no longer fail the build.
- **`updateName()` on contrib spans:** breaks rule 1.
- **A fixed list of reserved namespaces:** it goes stale. It is only a fallback if the namespaces cannot be read
  from the package, and that needs a new decision.
- **A company-wide or reverse-domain prefix:** the attributes are used only inside the company, and such a prefix
  does not say which application owns the attribute.

## Date

2026-11-30

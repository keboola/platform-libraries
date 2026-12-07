# 0011. Method tracing: `Spans::traceMethod()` and `#[WithSpan]` with handlers of the package

> Record [0045](0045-signal-that-a-command-survives.md) replaces "also when the command handles the signal and finishes
> the call": a signal that a command handles and goes on after marks no call.

## Context

An application needs spans of its own, where a kind of work picks the code path
(record [0006](0006-span-ownership-and-naming.md)). The extension `opentelemetry` offers two ways: a hook on a
function, and the attributes `#[WithSpan]` and `#[SpanAttribute]` of the OpenTelemetry API. For the attributes the
extension calls two handlers that php.ini names, by default `WithSpanHandler::pre` and `::post` of the API.

Every span that is made current has to be detached again. The `post` handler of the API detaches the scope on the top
of the stack, which is another one when the traced code has left a scope attached.

## Decision

The package ships two ways to trace a method. Both detach their own scope only. There is no `inSpan()` helper.

- `Spans::traceMethod()`: a hook on a method, registered in code. A callback names the span for each call, after the
  code knows the value, or declines the call. The span records an exception and gets the status ERROR, unless a
  second callback says that the exception is no error. The exception continues unchanged.
- `#[WithSpan]` and `#[SpanAttribute]`, with handlers of the package. A service sets up nothing: while Composer loads
  the package, and unless the SDK is disabled, the package names its handlers in
  `opentelemetry.attr_pre_handler_function` and `opentelemetry.attr_post_handler_function` and, when
  `OTEL_PHP_AUTOLOAD_ENABLED` is on, turns on `opentelemetry.attr_hooks_enabled`.
- php.ini and `php_admin_value` win, and so does `php_ini` of a FrankenPHP Caddyfile. To turn the attributes off, set
  the switch there; a `php_value` of Off is overridden. The package names both handlers or neither: neither when
  php.ini names one, and neither, with a warning, when `php_admin_value` sets one.

| | `Spans::traceMethod()` | `#[WithSpan]` |
|---|---|---|
| Instrumentation scope | `keboola.opentelemetry_bundle.trace_method` | `keboola.opentelemetry_bundle.with_span` |
| Name | from the callback | the attribute, or `Class::method` |
| Kind | from the callback, `INTERNAL` | the attribute, `INTERNAL` |
| Attributes | from the callbacks | `code.function.name`, `code.file.path`, `code.line.number`, then those of the code |

- A call that ends without an exception has the status ERROR after a fatal error. So has a call that was running
  when a signal marked its command or script as failed (record [0016](0016-status-on-abnormal-end.md)), also when
  the command handles the signal and finishes the call. A plain `exit` gives no status.
- A method that returns by reference is traced like any other. A fiber that is destroyed while suspended in a traced
  method ends the span without a status.
- Calls are paired within a fiber, so fibers that suspend inside traced methods end their own spans. A generator gets
  one span for each time it runs up to a `yield` or its end, not one for the call.
- An error in tracing never reaches the traced code. `traceMethod()` logs one warning per method when a callback
  throws, with the class of the error only.
- A second `traceMethod()` for the same class and method does nothing, so a kernel that boots again does not double
  the spans.
- The attribute keys of `#[SpanAttribute]` and of `#[WithSpan]` are used as written. The application adds its prefix
  (record 0006). Their values pass the redaction of record [0027](0027-redaction-rules.md), which does **not** find
  a secret that is neither in a URL nor a Keboola token: do not mark such a parameter. The same holds for the names
  and attributes that `Spans::traceMethod()` records, and for every attribute that the application sets: what a
  service puts into a span is its responsibility.
- The container build warns when php.ini turns the switch off and a service class uses `#[WithSpan]`.

### What `#[WithSpan]` does not trace

- A method or function that already has a hook, of an instrumentation or of `traceMethod()`. The extension decides
  this once per function, and a hook on a class or interface covers its implementations. So the attribute on
  `request()` of an HTTP client does nothing where `opentelemetry-auto-symfony` is installed. `traceMethod()` on the
  class of the client adds a span around the one of the instrumentation, which hooks the interface. On the same class
  or interface as an instrumentation, its span is a child of that one.
- An override without the attribute of a marked method of a parent class. A marked method of an interface covers its
  implementations.
- A closure.
- A function that ran before Composer loaded the package.

A variadic method gets its span without any attribute of `#[SpanAttribute]`, not even of its other parameters (the
extension 1.5.0). A method that an interface declares records the marked ones, as the handler reads them itself.

## Why

Tested with the extension 1.5.0, API 1.13.0 and SDK 1.18.0, by the tests of the library on PHP 8.2 and 8.4 and, for
the two faults of upstream below, also on 8.3.

**The package can set the handlers itself.** All three settings are `PHP_INI_ALL`, and the extension reads them at the
first call of each function, not when it loads a class. `ini_set()` from the autoloader is therefore in time for a
class that is already loaded. It was tested in a command line process and, request by request, under mod_php, PHP-FPM
and FrankenPHP in classic mode. `get_cfg_var()` tells a value of php.ini (also of a file of `PHP_INI_SCAN_DIR`, and of
`-d`) from the default. It does not see `php_value` and `php_admin_value`. Measured under mod_php and PHP-FPM:

| Setting of the web server | Result |
|---|---|
| `php_value`, the switch Off | overridden: the attributes are on |
| `php_value`, a handler | overridden: both handlers are those of the package |
| `php_admin_value`, the switch Off | kept: no spans, and no warning, also none at the container build |
| `php_admin_value`, one handler | `ini_set()` fails for it; the package keeps neither of its own and warns |

Without the last rule, one handler of the API and one of the package were in use, and every marked call left its span
current.

FrankenPHP 1.14.0 in classic mode has `php_ini` of the Caddyfile instead of these two, and it counts as php.ini: with
the switch Off there, no span was made; with one handler named there, both handlers of the API stayed in use. No
warning was logged. The switch Off in an ini file was kept too.

**Off while tracing is off.** `OTEL_PHP_AUTOLOAD_ENABLED` is the switch of a deployment. With the attributes on and no
SDK, each marked call still cost about 4 µs.

**On without a setting of the service**, because the package configures itself (record
[0028](0028-package-owns-its-otel-defaults.md)). The cost: a `#[WithSpan]` in a dependency makes spans too.

**Handlers have to be functions, and the ones of the API can fail on PHP 8.4.** On PHP 8.4 with opcache off, which
is the default of the command line, so of cron jobs and consumers, the extension can fail to call a handler given as
`Class::method` while the traced function throws or calls `exit()`. It warns `Failed to initialize post hook
callable`, the span does not end, and it stays current, so later spans become its children. With the handler of the
API this happened when the first marked call of the process threw or exited and `WithSpanHandler` was not loaded before
that call started; later calls were handled. It did not happen with opcache on (also not under mod_php and PHP-FPM,
where it failed with opcache off), nor on PHP 8.2 and 8.3. A handler given as a function name worked in all cases.

To reproduce without this package (fails on PHP 8.4.28, passes there with `-d opcache.enable_cli=1`, and on 8.2.36 and
8.3.37): `composer require open-telemetry/api:^1.13 open-telemetry/sdk:^1.18`, set `OTEL_PHP_AUTOLOAD_ENABLED=true`,
`OTEL_TRACES_EXPORTER=console`, `OTEL_METRICS_EXPORTER=none` and `OTEL_LOGS_EXPORTER=none`, and run
`php -d opentelemetry.attr_hooks_enabled=On` on:

```php
<?php

require __DIR__ . '/vendor/autoload.php';

use OpenTelemetry\API\Instrumentation\WithSpan;
use OpenTelemetry\API\Trace\Span;

class Service
{
    #[WithSpan]
    public function fail(): void
    {
        throw new RuntimeException('boom');
    }
}

try {
    (new Service())->fail();
} catch (RuntimeException) {
    echo "caught\n";
}
// prints the second text on PHP 8.4, "ok" on 8.2 and 8.3
echo Span::getCurrent()->getContext()->isValid() ? "BUG: the span of fail() is still current\n" : "ok\n";
```

By its source, the `main` branch of the extension on 2026-12-01 still prepares the call before it sets the pending
exception aside. It was not built or run. No upstream report was found.

**The extension 1.5.0 can record an argument that no one has marked.** For a parameter without its own
`#[SpanAttribute]`, it searches the interfaces of the class at the position of the interface in the list of
interfaces instead of the position of the parameter. With the same setup as above, this records `password` on PHP
8.2.36, 8.3.37 and 8.4.28:

```php
<?php

require __DIR__ . '/vendor/autoload.php';

use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;

interface LoginInterface
{
    #[WithSpan]
    public function login(#[SpanAttribute] string $user, string $password): void;
}

class Login implements LoginInterface
{
    public function login(string $user, string $password): void
    {
    }
}

(new Login())->login('alice', 'the-password'); // attributes: "user": "alice", "password": "the-password"
```

Fixed upstream after 1.5.0 by
[opentelemetry-php-instrumentation#334](https://github.com/open-telemetry/opentelemetry-php-instrumentation/pull/334),
in no release on 2026-12-01. So for a method that an interface declares, the handler of the package reads the
attributes itself and ignores those of the extension.

**Only marked methods get a span.** The extension keeps the hook that it makes for a marked method also for
subclasses. An override without the attribute was traced when the parent method ran first in the process, and not
otherwise. The handler checks the declaration of the method, so the order does not matter. For closures the same
mechanism is worse: by the source, PHP 8.2 and 8.3 name every closure of a namespace alike, so one marked closure
would hook the others. The handler cannot tell them apart and traces none.

**Own scope.** A traced method that leaves a scope attached keeps its own span right: the span ends with its data,
the scope of the method is removed from below the other one, and the other span stays open and current. Nothing is
reported with `zend.assertions=1`, because the package attaches through `Context::storage()` (a scope of
`activate()` reports any other order).

**Cost per call**, PHP 8.4 on a laptop (i7-1280P), opcache on, median of 30 rounds of 2000 calls, without export:

| | SDK recording | no-op provider |
|---|---|---|
| plain method, attribute hooks on | 0.03 µs | 0.03 µs |
| `traceMethod()` | 10 µs | 3.3 µs |
| `#[WithSpan]`, handlers of the package | 11 to 12 µs | 3.9 µs |
| `#[WithSpan]`, handlers of the API (calls that return) | 11 µs | 3.9 µs |

With tracing off the attributes are off, and a marked call costs as a plain one; a method of `traceMethod()` still
costs the amount of the no-op provider. PHP 8.2 gave the same within 2 µs. Runs differ by 1 to 2 µs, which is more than the difference between the two sets
of handlers. A span costs about as much as any other span of the SDK, plus its export
(record [0024](0024-protobuf-extension-recommended.md)). Trace units of work, not small methods in loops.

## Alternatives rejected

- **The handlers of the API:** they detach the scope on the top of the stack, and on PHP 8.4 they can leave the span
  of a call that throws open.
- **`inSpan()`, a helper that takes a closure:** two ways in code are enough, and each such call changes the code it
  traces.
- **A php.ini line in every image:** each service would have to remember it.
- **Prefixing the keys of `#[SpanAttribute]` with the app name:** the handler cannot tell a key of the semantic
  conventions from a custom one.
- **A span for every override of a marked method:** it depends on which class ran first.

## Date

2026-12-01

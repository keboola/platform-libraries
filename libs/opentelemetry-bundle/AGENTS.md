# AGENTS.md

Guidance for AI coding agents working on the `opentelemetry-bundle` library.

`README.md` states what the package is and its status. `docs/decisions/` holds every design decision with its
reasons. Root `AGENTS.md` has the monorepo conventions.

## Contributing — this repository is a mirror; pull requests go to the monorepo

`opentelemetry-bundle` is developed in the
**[keboola/platform-libraries](https://github.com/keboola/platform-libraries)**
monorepo, under `libs/opentelemetry-bundle/`. It is published to the standalone
**[keboola/opentelemetry-bundle](https://github.com/keboola/opentelemetry-bundle)** repository only so that
Composer can install it — that repository is a **read-only mirror**. CI re-splits the monorepo subdirectory
into it on every green build and force-pushes the result, so any commit made there is overwritten and lost.

- **Open pull requests against `keboola/platform-libraries`, never against `keboola/opentelemetry-bundle`.**
  A pull request on the mirror cannot be merged and will be closed.
- If the checkout you are in has no `libs/` directory at its root, you are in the mirror. Stop, clone
  `keboola/platform-libraries`, and make the change in `libs/opentelemetry-bundle/` there.
- Commit messages are Conventional Commits scoped to the library: `fix(opentelemetry-bundle): …`.
- A release is a `opentelemetry-bundle/<version>` tag pushed in the monorepo; the mirror's tag is derived from
  it with the `opentelemetry-bundle/` prefix stripped.
- Monorepo-wide conventions (Docker-based dev workflow, coding standards, CI layout) are in the monorepo's
  root `AGENTS.md`.

## Commands

The library does **not** use the shared `dev82`/`dev84` images: it needs the `opentelemetry` extension, so it has its
own `docker/Dockerfile`. One Compose service, `dev-opentelemetry-bundle`, runs every suite. Its image is the
`php:*-apache` one with PHP-FPM, FrankenPHP, RoadRunner (`rr`) and the extensions `opentelemetry`, `protobuf`, `apcu`
(on in the command line too), `pcntl`, `sockets` and `pdo_mysql`. The `PHP_VERSION` variable of the shell selects the
PHP version, 8.2 by default, and each version has its own image tag.

```bash
docker compose build dev-opentelemetry-bundle
docker compose run --rm --no-deps dev-opentelemetry-bundle bash -c 'composer install && composer ci'
docker compose run --rm dev-opentelemetry-bundle bash -c 'composer install && composer tests-integration'
docker compose run --rm dev-opentelemetry-bundle bash -c 'composer install && composer tests-web'

PHP_VERSION=8.4 docker compose build dev-opentelemetry-bundle
PHP_VERSION=8.4 docker compose run --rm --no-deps dev-opentelemetry-bundle bash -c 'composer update && composer ci'
```

- The service depends on MySQL, which the `integration` and `web` suites need. `--no-deps` leaves it out for
  `composer ci`.
- `composer ci` runs validate, phpcs, PHPStan (level max) and the `unit` test suite. It does **not** run the
  integration suite.
- The PHP versions share one `vendor/` directory. After switching between PHP 8.2 and 8.4, run `composer update`.
- The integration test of the installed package runs `composer install` and needs access to Packagist.
- CI runs the integration job and the web server job on PHP 8.4. It runs the unit job on PHP 8.2 and 8.4
  with Symfony 6.4 and 7.4, plus PHP 8.4 with the newest Symfony 8, plus PHP 8.2 and 8.4 with the lowest versions
  (`composer update --prefer-lowest`). That run sets `COMPOSER_NO_SECURITY_BLOCKING=1`: without it Composer skips
  versions with security advisories and installs newer ones than the declared floors. Locally, pass it the same way,
  with `-e`. Several `require-dev` entries are only floors for that run: they keep out old versions of indirect
  dependencies that report deprecations on PHP 8.4, or that the tests cannot use.
  Select a Symfony version locally with `-e SYMFONY_REQUIRE='6.4.*'`, then run `composer update`.
- CI also runs the job `no-protobuf` on PHP 8.4: it removes `/usr/local/etc/php/conf.d/docker-php-ext-protobuf.ini` in
  the container, sets `TEST_WITHOUT_PROTOBUF=1` and runs the `integration` and `web` suites (record
  [0038](docs/decisions/0038-ci-job-without-protobuf.md)). To run it locally, do the same in
  `docker compose run --rm -e TEST_WITHOUT_PROTOBUF=1 dev-opentelemetry-bundle bash`. A test that asserts a loaded
  extension reads the flag through `tests/Support/Extensions.php`. Run the `unit` suite without the extension locally
  after a change to the export. Compare the JSON of an export with the keys sorted:
  the extension and the library write them in another order.
- Symfony is selected with `^8.0`, not `8.0.*`: Composer blocks the 8.0 releases for security advisories.

## Gotchas

- `register.php` runs in every PHP process that loads Composer, **PHPUnit included**: it hooks the RoadRunner worker
  and, unless `OTEL_SDK_DISABLED=true`, it registers the setting defaults, the three span exporter factories, the span
  suppression, a hook on `MessageBusInterface::dispatch` that describes the `CONSUME` span of the instrumentation
  (`src/Messenger/ConsumeSpanAttributes.php`, record `0041`), a hook on `Application::run()` that starts the span of the console
  run (`src/Console/ConsoleRunSpan.php`, record `0044`: the tests of the console, with a global provider, see its spans
  through `SpanRecorder::exportedSpans()`), a shutdown function, the handlers of `#[WithSpan]` (only
  while tracing is on or php.ini turns the attributes on) and, in the command line, the clock. A test that needs
  another environment or an untouched SDK starts a new process (`tests/Support/PhpProcess.php`).
- Inside this repository the package is the root package, whose `autoload.files` load last. What depends on the load
  order is tested with the package installed as a dependency (`tests/Integration/Sdk/InstalledPackageTest.php`).
- Settings with a default of the package are in `src/Sdk/PackageDefaults.php` (record `0028`), except the
  export timeout (record `0047`), which `src/Export/FailFastOtlpTransportFactory.php` applies. Do not write them
  to the environment.
- The handlers of `#[WithSpan]` have to stay functions with `void` returns, and the post hooks keep `$result`,
  `$returnValue` and `$exception` without a type (`src/Tracing/with-span-handlers.php`, record `0011`). PHPUnit starts
  with tracing off, so a test of `#[WithSpan]` in its process turns `opentelemetry.attr_hooks_enabled` on itself. A hook stays for the life of a process, so a test of
  `Spans::traceMethod()` needs a method of its own, and a test that depends on which call came first needs a new process.
- Redaction tests plant `SECRET-CANARY` values and check the whole exported payload. Add one for every new rule.
- The canary run covers every run mode on MySQL (`tests/Integration/Canary`, `tests/Web/CanaryTest.php`, the shared
  work in `tests/Support/Canary`). Plant a canary there for every new rule and every new place that records text. A
  new limit goes into record 0027 and into the known leaks of the run.
- `tests/Unit/ReadmeTest.php` compares the `traceMethod()` example of `README.md` with
  `tests/Support/PhpStan/ReadmeNames.php`, which PHPStan analyses. Change both together.
- `src/Testing` is public API for the test suites of services (records 0032 and 0046). It must work without the
  `require-dev` packages of the library, except PHPUnit.
- The package ships no RoadRunner runtime: it hooks the worker (`src/RoadRunner/WorkerLoopHook.php`, record `0018`).
  The integration tests start `rr` with `tests/Support/roadrunner/app.php` and the runners of
  `tests/Support/Service/`, which know nothing about the package. A worker must write nothing to its standard output,
  which carries the protocol of RoadRunner.
- The Messenger tests run an application in a new process (`tests/Support/app/messenger.php`). Its in-memory
  workers run with `--no-reset`: a reset of the services empties the queues of that transport. Messenger 6.4, 7.4 and
  8 differ in when they flush a batch handler and in how listeners declare priorities: run all three.
- The transport packages in `require-dev` (SQS, Pub/Sub, Azure Service Bus) are for the tests that send the headers
  through their code (record 0019) and for the tests that name the system of a message by the stamp of its receiver
  (`ConsumeSpanAttributesTest`, `TransportRoundTripTest`, record 0041).
- The image and its extensions live in `docker/Dockerfile`. Keep them out of the root `Dockerfile`: a change there
  runs the tests of every library. Every job but `no-protobuf` runs with every extension, so a test of the package
  without an optional extension has to turn it off or replace the check itself.
- Every design decision gets a record in `docs/decisions/` (record `0001` has the format) in the same pull
  request as the code. This directory is published to a public repository: no private information.
- `auto-curl`, `auto-psr18`, `auto-doctrine` and `symfony-sdk-bundle` are in Composer `conflict` on purpose
  (records 0008, 0009, 0022 and 0010). So is `spiral/roadrunner-http` 5 and newer: raise that limit only with the
  RoadRunner tests run on the new major (record 0018).
- `tests/Web` runs Apache with mod_php, PHP-FPM and FrankenPHP in classic mode, with its own command,
  `composer tests-web`. It waits 30 s twice, for the pause of the export to end.

## FrankenPHP in the image

FrankenPHP needs a thread-safe (ZTS) PHP, which the PHP of the image is not, and one Compose service runs every
suite. So the `frankenphp` stage of the Dockerfile starts from the official
`dunglas/frankenphp:<FRANKENPHP_VERSION>-php<PHP_VERSION>-bookworm`, installs the same `PHP_EXTENSIONS`, and the
image copies these files from it:

| File | What it is |
|---|---|
| `/usr/local/bin/frankenphp` | the server |
| `/usr/local/lib/libphp.so` | the thread-safe PHP. The `libphp.so` of mod_php is in `/usr/lib/apache2/modules` |
| `/usr/local/lib/libwatcher-c.so*` | a library of FrankenPHP that the PHP images do not have |
| `/usr/local/lib/libbrotli*.so*` | brotli, newer than the one of Debian in the PHP image. The copies take precedence for every program of the image |
| `/usr/local/lib/php/extensions/no-debug-zts-*` | the extensions built for the thread-safe PHP |

- Both PHP builds read `/usr/local/etc/php/conf.d`, each loading the extensions of its own directory, so an ini file
  there applies to both.
- The environment of the official image is not copied. `tests/Support/FrankenPhpServer.php` sets `GODEBUG`,
  `XDG_CONFIG_HOME` and `XDG_DATA_HOME` for its server.
- The image has no `php` binary of the thread-safe build.
- When you raise `FRANKENPHP_VERSION`: the build fails if the official image lacks a file of the table, if the
  extensions of the thread-safe PHP are not copied, or if a copied file needs a library that the image does not have.
  It does not fail when brotli is not copied: the one of Debian takes its place. `composer tests-integration` runs
  `frankenphp version`; `composer tests-web` checks that a FrankenPHP server loads every extension. Compare the
  libraries that `ldd` names in the official image with the table.


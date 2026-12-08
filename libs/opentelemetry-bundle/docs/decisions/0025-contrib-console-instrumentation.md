# 0025. The console instrumentation that contrib proposes: guard against it, and pin if needed

> Record [0044](0044-console-root-span-starts-at-application-run.md) changes the root: the span of the bundle now starts at
> `Application::run()`, so the span of contrib is its child, and for an untraced command it is dropped with the trace, unless the switch
> is off or the process is a RoadRunner worker.

## Context

[opentelemetry-php-contrib#661](https://github.com/open-telemetry/opentelemetry-php-contrib/pull/661) adds a console
instrumentation to `opentelemetry-auto-symfony`, under the same on/off switch as the parts that the package needs. It
is not released (open on 2026-11-30, head `953a470f`). As proposed, it:

- hooks `Application::doRun()`, which runs before the `console.command` event;
- creates an `INTERNAL` span named by the first argument of the input, in the scope
  `io.opentelemetry.contrib.php.symfony_console`;
- ends it by taking whatever scope is on the top of the context stack;
- traces every command, daemons included.

## Decision

- No request to the upstream project.
- The console tracer of the bundle (record [0017](0017-console-root-spans.md)) already starts no span while a valid
  span is current. So with the proposed instrumentation there is one root, the one of contrib. The bundle never
  renames or changes it (record [0006](0006-span-ownership-and-naming.md)).
- For a command that gets no root because of `console.untraced_commands`, `KBC_OTEL_TRACE_CLI` or `RR_MODE`, the bundle makes the context without
  the span current on top of the span of contrib, and removes it when the command ends. The other values of the
  context stay. Each unit of work is then a trace of its own, and contrib still finds its own scope on the top.
- A span of this scope that is created inside a root of the bundle stays its child.
- A test runs a command in its own process with the installed `auto-symfony` and fails when the root is not the one
  of the bundle. If a release with the instrumentation appears before the guard is proven against it, a patch release
  of this package adds it to Composer `conflict`.

## Why

- The package needs the other parts of `auto-symfony`, and they share one switch.
- The guard is tested with a stand-in that has the hook, the scope, the span kind and the end of the proposal, also
  with an application that overrides `doRun()`. The unchanged instrumentation of the proposal at that head, run next
  to `auto-symfony` 1.7.1 in a FrameworkBundle application, showed the same: no other root, no rename, and the units
  of a daemon apart. A release can differ from the proposal.
- The test sees a release only when the CI of the library runs
  (record [0015](0015-no-latest-contrib-ci-job.md)).

Cost, while the span of contrib is the root:

- it has no `process.exit.code`;
- an application of FrameworkBundle gets two of its spans with the same name, one inside the other, because its
  `doRun()` calls the one of Symfony Console and both are hooked;
- when a signal ends the process inside a command, the end of contrib runs before the package ends the open spans,
  and takes the scope on the top. The bundle therefore marks the current span before the process ends, and the spans
  still open at shutdown. Each end of contrib takes one scope, so the inner one of the two spans, or a further span
  that the command had open, can end without a status. A command that handles the signal and finishes leaves the span
  of contrib without a status;
- its name comes from the input, so an abbreviation of a command gives another name;
- a command gets a span also when it is in `console.untraced_commands`, with `KBC_OTEL_TRACE_CLI` off and in a
  RoadRunner worker;
- a daemon still gets one span over its whole life. With the switch off, its units are not in it. With the switch on,
  they are, except for the work of a Messenger worker
  (record [0019](0019-messenger-trace-context-in-headers.md)).

## Alternatives rejected

- **Detaching the scope of contrib for a daemon:** its end takes the top scope, so it would then end
  the span below, such as the span of the process.
- **A root of the bundle under the span of contrib:** two spans for one command.
- **`conflict` before a release exists:** there is no version to name.
- **`OTEL_PHP_DISABLED_INSTRUMENTATIONS=symfony`:** it also turns off the server, Messenger and HttpClient spans.

## Date

2026-11-30

# 0030. The span of a command line process, and signals in plain scripts

## Context

A script, or a job in its own container, has no instrumentation that gives it a root span. Whoever starts it can
pass the trace context in the environment. A script without a signal handler loses its spans on `SIGTERM` or
`SIGINT`: nothing runs its shutdown functions.

## Decision

`ProcessSpan::start($name, $carrier)`:

- starts a `SERVER` span and makes it the current one for the rest of the process;
- continues the trace of the carrier, otherwise of the environment variables of the configured propagator
  (`TRACEPARENT`, `TRACESTATE`), otherwise starts a new trace;
- returns the span. The package ends it when the process ends.

The spans that are still in scope end **after the shutdown functions that were registered before the shutdown
began**, and still before the SDK exports. So the work of a cleanup in a shutdown function belongs to the process
span. This changes when record [0016](0016-status-on-abnormal-end.md) ends the spans, not their status. The type
of a fatal error is read before those functions run.

`SignalExit::install()`, for scripts without Symfony Console:

- handles `SIGTERM` and `SIGINT`: the spans in scope get ERROR `terminated by signal <number>`, and the script ends
  as with `exit(128 + <number>)`, so with 143 or 130;
- ignores a signal that arrives once the process is ending, so the export is not cut short;
- replaces a handler that the script has for one of the two signals, and logs a warning. A signal that the script
  has set to be ignored with `pcntl_signal()` stays ignored. PHP does not report an ignored signal that the process
  inherited, for example in a background job of a shell, so the package handles that one: after `install()` it
  ends the script, which it otherwise would not;
- does nothing and returns `false` outside the command line, and without `ext-pcntl`, where it also logs a warning.

`ShutdownSpanCloser::failOpenSpans($description)` stores the description for the spans that are open at the end. A
fatal error replaces it.

## Why

Tested with PHP 8.4, sdk 1.18.0 and 1.17.0, and PHP 8.2 for all but the signals.

- Without a handler, a script that gets `SIGTERM` or `SIGINT` ended at once and exported nothing. As the first
  process of a container, as in a pod, the signal does not end it: a busy script ran on until `SIGKILL` and exported
  nothing, and a script in `sleep()` woke up early and ended with code 0, as if its work was done.
- With `SignalExit`, both cases ended with 143 or 130 and exported once, also as the first process of a container.
  With a collector that does not answer, the end took 200 ms longer.
- The stop signal of a container is the `STOPSIGNAL` of its image, `SIGTERM` when it sets none. The official
  `php:*-apache` and `php:*-fpm` images set `SIGWINCH` and `SIGQUIT`. A script with `SignalExit`, as the first
  process of a container that is stopped with one of them, exported nothing and was killed; one in `sleep()` that got
  `SIGQUIT` woke up and ended with code 0 and no status. A job in such an image has to be stopped with `SIGTERM`:
  set `STOPSIGNAL SIGTERM` in the image, or `lifecycle.stopSignal` of the pod where the cluster supports it (not
  tested).
- Amendment (2026-12-01): for an image that also serves requests with Apache or PHP-FPM, set
  `lifecycle.stopSignal: SIGTERM` on the command and job pods instead of `STOPSIGNAL` in the image. With `SIGTERM`,
  these servers lose the requests in progress (record [0029](0029-web-server-processes.md)).
- Symfony Console has the same exposure with its own signal handling: no version up to 8.2 handles `SIGWINCH`, and
  6.4 does not handle `SIGQUIT`.
- PHP does not tell a shutdown function the exit code. A script that ends with `exit(3)` keeps that code, and its
  span has no status. A script that wants ERROR sets it on the span.
- The span is attached to the context storage and not with `activate()`. With `zend.assertions=1`, the scope of
  `activate()` reports a notice when something else detaches it.

Limits:

- The script ends inside the signal handler: `finally` blocks do not run.
- The handler runs between two steps of PHP. `sleep()` and `stream_select()` are interrupted. A cURL request delays
  the handler until the request ends, at the latest at its timeout. A script blocked in `fgets(STDIN)` did not run
  the handler at all: it was killed and exported nothing.
- A signal that arrives during an export in the middle of the work (after 2048 spans, or 10 minutes) loses what was
  not sent yet, the process span included: 2048 of 2050 spans arrived in a test.
- With `zend.assertions=1`, as without a `php.ini`, a script that ends, by a signal or `exit()`, while it holds a
  scope that it activated with `activate()`, prints a notice for it. An error handler that throws, as that of Symfony
  in debug mode, makes it a fatal error: the script ended with 255 instead of 143 or its own code, and its spans had
  the status `PHP fatal error E_ERROR`. The scope of `ProcessSpan` reports nothing.
- A shutdown function that throws, calls `exit()` or ends in a fatal error stops the shutdown functions that are
  left, the export of the SDK among them: nothing is exported.
- A shutdown function that another one registers runs after the export, so its spans are lost.
- A shutdown function that shuts the tracer provider down loses the spans that are still open then (follows from the
  SDK, not tested).
- Other signals, such as `SIGHUP` and `SIGQUIT`, act as without the package.

## Alternatives rejected

- **Ending the process span in its own shutdown function:** the shutdown closer runs first and ends every span in
  scope, and a cleanup of the script would start a trace of its own.
- **An exit code on the span:** PHP offers no way to read it, and a method to call before each `exit` is easy to
  forget.
- **Exit code 0 after a signal, as Symfony Console does:** a stopped script would look successful to whatever runs
  it.
- **Handling signals without being asked:** it replaces handlers, and commands of Symfony Console and Messenger have
  their own.

## Date

2026-11-30, stop signal of an image that also serves requests added 2026-12-01

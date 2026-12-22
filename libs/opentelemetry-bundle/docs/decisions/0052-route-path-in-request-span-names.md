# 0052. Request spans are named by the path of the route

## Context

`opentelemetry-auto-symfony` names the server span `<method> <route name>`, such as `GET app_show`, and sets
`http.route` to the route name. The HTTP semantic conventions want `http.route` to be the path template of the route,
such as `/apps/{appId}`, and the span name `<method> <http.route>`
([HTTP spans](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/http/http-spans.md#name)). Services
written in Go with [`keboola/go-opentelemetry`](https://github.com/keboola/go-opentelemetry) do that, so the same
request has another name and another `http.route` in the two languages.

## Decision

- A listener of `kernel.terminate` with the lowest priority replaces the request attribute `_route` with the path of
  the route. `opentelemetry-auto-symfony` reads the attribute right after the listeners, for the name and for
  `http.route`.
- This is the one exception to rule 1 of record [0006](0006-span-ownership-and-naming.md): the package changes what
  contrib reads, and so the name of a contrib span. It still calls no `updateName()` on that span.
- The path is the one of the route definition, as Symfony holds it: inline requirements and defaults are not part of
  it, parameters of the container are resolved, an optional parameter stays in it (`/blog/{page}`), and the listener
  removes the `!` of an important placeholder.
- A localized route and a list of paths give the path that matched. Symfony stores them as routes `<name>.<locale>`
  with `_canonical_route` and `_locale` among their defaults, and the request holds `<name>` and `_locale`. So the
  file keeps the paths by name and locale, taken from those defaults and not from the name of the route: a route that
  the application itself names `news.en` has nothing to do with the route `news`. A list of paths in an attribute
  also has a route `<name>`, which holds the first path only.
- The paths by route name and locale are written to a file in the build directory when the container is built (a cache
  warmer), and read from it once per process. Outside debug no request loads the routes or writes the file. In debug a
  request writes it when it is missing or a route has changed.
- The listener leaves the attribute alone, and the name stays as contrib makes it, when the request has no recorded
  server span, the router does not know the route name, the application has no router, or outside debug the file is
  missing.
- The warmer catches a failure to load the routes and logs a warning. It is not optional, so it runs at the first boot
  of any command, and telemetry must not stop one. Symfony's own router warmer is optional.

## Why

- The exception follows a published convention and gives both languages one form. The reasons for rule 1 weigh
  little here: the name does not depend on the order of hooks, as every listener of an event runs before a hook on
  the method that dispatches it returns, and the change under dashboards comes with a release that says so.
- A path template is defined in the code, so the number of names stays the number of routes.
- Loading the route collection on each request is too slow. PHP 8.2, Symfony 7.4, attribute routes, debug off,
  OPcache on, one process:

| Routes | `getRouteCollection()`, median | Reading the file, median |
|---|---|---|
| 50 | 0.5 ms | under 0.001 ms |
| 300 | 3 ms | under 0.001 ms |
| 900 | 12 ms | under 0.001 ms |

  Without OPcache, reading the file of 900 routes costs under 1 ms.

- Tested with a listener that sets `_route`: the exported name follows on mod_php, PHP-FPM and RoadRunner 3.2.0.
  The three releases of contrib that the package allows, 1.7.1 to 1.7.3, read `_route` in the same place.

Limits:

- An exception that no listener turns into a response ends the span before `kernel.terminate`: its name is the
  method alone, as before.
- A listener of `kernel.terminate` that throws keeps the later ones from running: the name keeps the route name.
- After the termination of a traced request `_route` holds the path. A test that reads the route name after the
  termination sees the path while tracing is on. That includes `assertRouteSame()` in a `WebTestCase`, whose client
  terminates the kernel within the request.
- It depends on contrib reading `_route` and keeping the server span in the request attributes. If either changes,
  names are those of contrib again and the tests of the package fail.

## Alternatives rejected

- **`updateName()` and `http.route` set by the package:** contrib sets both again after the listeners.
- **A hook of the package that renames the span after the one of contrib:** the span is ended by then, and the order
  of two hooks on one method depends on the order in which they were registered.
- **Restoring `_route` after contrib has read it:** nothing of the application runs after `kernel.terminate`, and it
  would need a hook on the application kernel for a case that only tests with tracing on can see.
- **The route collection of the router on each request:** the cost above.
- **Writing the file on the first request that misses it:** where the build directory is read-only, every request
  would load the routes and fail to write them. A map in memory does not help under PHP-FPM, where it lasts for one
  request.
- **The path rebuilt from the URL and the route parameters:** a value that is not found stays in the name, so the
  number of names has no bound.

## Date

2026-12-22

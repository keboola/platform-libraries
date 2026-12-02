# 0021. Zend Framework 1 is out of scope

## Context

One application still has a Zend Framework 1 part, with its own code for route names and custom span attributes.

## Decision

The package has nothing specific to Zend Framework 1. Such code stays in the application that needs it.

## Why

- Zend Framework 1 is going away soon.
- The code would serve one application and would have to be removed from the shared package later.
- Database spans of that part still come from the PDO instrumentation, which needs no framework support.

## Alternatives rejected

- **Move the route naming and attributes into the package:** every service would carry code that only one uses,
  with a short life.

## Date

2026-11-30

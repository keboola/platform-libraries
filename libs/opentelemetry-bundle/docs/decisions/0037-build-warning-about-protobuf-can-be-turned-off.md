# 0037. The build warning about a missing `protobuf` extension can be turned off

## Context

Record [0024](0024-protobuf-extension-recommended.md) makes the bundle log one warning when the container is built
without the PHP extension `protobuf`. A service that compiles its container at every process start, for example with
`cache:clear` in the entrypoint of its container, prints the warning at every start. A service may also have decided
against the extension, and the warning then repeats an answer that it has already given.

## Decision

The bundle has the setting `keboola_open_telemetry.build_warnings.missing_protobuf`, a boolean. The default is
`true`: the container build logs the warning, as record 0024 says. With `false`, the build does not log it.

- The setting turns off this one warning. The other warnings of the build stay, such as the one about
  `#[WithSpan]` turned off in php.ini.
- The export does not change: without the extension, the library `google/protobuf` encodes the spans, which costs
  more CPU (record 0024).
- Like the other settings, it is read when the container is built, so an environment variable cannot set it.

```yaml
keboola_open_telemetry:
    build_warnings:
        missing_protobuf: false
```

## Why

- A message that a service cannot act on, or has decided not to act on, makes it ignore the next message of the
  bundle.
- A setting of the bundle, not an environment variable, because the warning is logged in the build of the container,
  where the environment of the deployment is not set (record 0024).
- The node `build_warnings` leaves room for the other warnings of the build, each with its own switch, without a
  switch for all of them.

## Alternatives rejected

- **One setting that turns off every warning of the build:** a service that does not want the one about the
  extension would lose the one about `#[WithSpan]`.
- **A warning that the bundle logs only once per image:** the bundle has no place to remember it between processes.
- **No warning by default:** a missing extension then shows only as CPU time.

## Date

2026-12-04

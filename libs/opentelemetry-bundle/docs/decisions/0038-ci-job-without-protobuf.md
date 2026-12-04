# 0038. A CI job runs the tests without the `protobuf` extension

## Context

The image of the package installs the PHP extension `protobuf`, and the tests assert that it is loaded. Record
[0024](0024-protobuf-extension-recommended.md) makes the extension a recommendation, so a service may run without it
and export through the library `google/protobuf`. No job ran the export that way.

## Decision

The workflow of the package has the job `no-protobuf`. It uses the image of the other jobs, removes the file
`docker-php-ext-protobuf.ini` of the extension in the container, checks that `php -m` does not list the extension,
and runs the `integration` and `web` suites on PHP 8.4. The jobs that exist stay as they are, and the `unit` suite
runs only in them.

The job sets `TEST_WITHOUT_PROTOBUF=1`. The tests that assert the extension read it (`tests/Support/Extensions.php`):
with the flag they assert that the extension is **not** loaded, also by the PHP of each web server, and without it
they assert that it is. So the job fails when the removal does nothing, and the other jobs fail when the image loses
the extension. Nothing is skipped.

## Why

- The `integration` and `web` suites export spans to the test collector over OTLP, through real PHP processes and
  web servers. That is the export that goes through the library `google/protobuf` without the extension, and
  it is what no job ran. The `unit` suite does not export over the wire, so a second run of it would test the same code
  again for the time of a job.
- A local run of the `unit` suite without the extension found a test that depended on it: the file
  `tests/Unit/Export/redaction-on.json` held the order of the JSON keys of the extension, and the library writes
  `flags` at another place. The content is the same, so the test now sorts the keys of both sides. The suite stays out of
  the job, so the next test of this kind is found by a local run (`libs/opentelemetry-bundle/AGENTS.md`).
- The same image keeps the two ways of exporting on the same versions of everything else. The removal happens at
  run time, so no second image is built.
- Tested with PHP 8.2 on a local run: 78 integration and 68 web tests pass without the extension, and so do the 1021
  unit tests.

## Alternatives rejected

- **A second Dockerfile or build argument without the extension:** another image to build and keep in step, for a
  difference that one file removal gives.
- **Skipping the assertions when the extension is missing:** a job without the extension could not tell a working
  removal from a broken image.
- **Running the unit suite in the job as well:** it would repeat the encoder tests that the two other suites cover.
- **Running the job on every PHP and Symfony version:** the encoder does not depend on them. One job is enough.

## Date

2026-12-04

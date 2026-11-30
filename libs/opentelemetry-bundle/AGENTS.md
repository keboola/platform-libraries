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

The library does **not** use the shared `dev82`/`dev84` images: it needs the `opentelemetry` extension, so it has
its own `docker/Dockerfile` with the stages `unit` and `integration`.

| Compose service | PHP | Extensions and tools | Runs |
|---|---|---|---|
| `dev-opentelemetry-bundle` | 8.2 | `opentelemetry` | `composer ci` |
| `dev-opentelemetry-bundle-php84` | 8.4 | `opentelemetry` | `composer ci` |
| `dev-opentelemetry-bundle-integration` | 8.4 | also `protobuf`, `apcu`, `pcntl`, `pdo_mysql`, `rr`; MySQL | `composer tests-integration` |

```bash
docker compose build dev-opentelemetry-bundle
docker compose run --rm dev-opentelemetry-bundle bash -c 'composer install && composer ci'
```

- `composer ci` runs validate, phpcs, PHPStan (level max) and the `unit` test suite. It does **not** run the
  integration suite.
- CI runs the unit job on PHP 8.2 and 8.4 with Symfony 6.4 and 7.4, plus PHP 8.4 with the newest Symfony 8.
  Select a Symfony version locally with `-e SYMFONY_REQUIRE='6.4.*'`, then run `composer update`.
- Symfony is selected with `^8.0`, not `8.0.*`: Composer blocks the 8.0 releases for security advisories.

## Gotchas

- The `integration` image and its extensions live in `docker/Dockerfile`. Keep them out of the root `Dockerfile`:
  a change there runs the tests of every library.
- Every design decision gets a record in `docs/decisions/` (record `0001` has the format) in the same pull
  request as the code. This directory is published to a public repository: no private information.
- `auto-curl`, `auto-psr18`, `auto-doctrine` and `symfony-sdk-bundle` are in Composer `conflict` on purpose
  (records 0008, 0009, 0022 and 0010).

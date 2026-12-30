# AGENTS.md

Guidance for AI coding agents working on the `api-bundle` library.

See `README.md` for the public API (configuration reference, auth attributes, token exchange, the
`AuthenticatorTestTrait` helpers) and the root `AGENTS.md` for monorepo conventions. This file only adds
what neither covers.

## Contributing — this repository is a mirror; pull requests go to the monorepo

`api-bundle` is developed in the
**[keboola/platform-libraries](https://github.com/keboola/platform-libraries)**
monorepo, under `libs/api-bundle/`. It is published to the standalone
**[keboola/api-bundle](https://github.com/keboola/api-bundle)** repository only so that Composer can
install it — that repository is a **read-only mirror**. CI re-splits the monorepo subdirectory into
it on every green build and force-pushes the result, so any commit made there is overwritten and lost.

- **Open pull requests against `keboola/platform-libraries`, never against `keboola/api-bundle`.**
  A pull request on the mirror cannot be merged and will be closed.
- If the checkout you are in has no `libs/` directory at its root, you are in the mirror. Stop, clone
  `keboola/platform-libraries`, and make the change in `libs/api-bundle/` there.
- Commit messages are Conventional Commits scoped to the library: `fix(api-bundle): …`.
- A release is an `api-bundle/<version>` tag pushed in the monorepo; the mirror's tag is derived from it
  with the `api-bundle/` prefix stripped.
- Monorepo-wide conventions (Docker-based dev workflow, coding standards, CI layout) are in the monorepo's
  root `AGENTS.md`.

## Commands

Docker service `dev-api-bundle` (PHP 8.3); no environment variables required.

```bash
docker compose run --rm dev-api-bundle composer ci    # validate + phpcs + phpstan + tests
docker compose run --rm dev-api-bundle vendor/bin/phpunit --filter testAuthenticate tests/Security/AttributeAuthenticatorTest.php
```

`composer.json` allows PHP 8.1+ (lower than the monorepo default) — keep syntax compatible even though CI
runs 8.3.

## How the authentication wiring fits together

`Security\AttributeAuthenticator` is the only Symfony authenticator; the per-scheme classes are not
firewall authenticators themselves. It:

1. asks `Util\ControllerReflector` for `AuthAttributeInterface` attributes on the resolved controller —
   `supports()` is false when there are none, so unguarded routes never enter this path;
2. resolves a `TokenAuthenticatorInterface` from an injected service locator **keyed by the attribute
   class name**;
3. runs `extractCredential()` → `authenticateToken()` → `authorizeToken()`, returning on the first success.

Consequences worth knowing:

- Attributes are OR'd and failures are accumulated, but only the **last** error is thrown — a controller
  with several attributes reports the last scheme's message, which can be misleading when debugging a 401.
  The one exception: a later "Authentication token is missing" does not replace an earlier error that has
  a 5xx code (e.g. `storage.maintenance`).
- Because the locator is keyed by attribute class, a missing optional client package surfaces as
  `Service "…\ApplicationTokenAuth" not found … smaller service locator` rather than a clear error.

Adding a scheme means four coordinated pieces: an attribute implementing `AuthAttributeInterface`, an
authenticator implementing `TokenAuthenticatorInterface`, a token implementing `TokenInterface`, and a
locator entry in `Resources/config/api_bundle.php`.

`StorageApiToken::getTokenType()` (`AuthType::STORAGE_TOKEN` / `AuthType::BEARER`) records the transport the
request actually used, so a bearer-carried value is never re-sent as an `X-StorageApi-Token`.

## Assertions

While `keboola_api.assertion_enabled` is on, `StorageApiTokenAuthenticator` hands every credential to
`Security\StorageApiToken\Assertion\AssertionTokenFactory`, and `AttributeAuthenticator` drops non-Storage
attributes for a request that carries one. `keboola_api.assertion_pods_enabled` does so for the token of a
pod and for a received assertion only. Keep these invariants:

- The token of a pod (`PodIdentity`) is exchanged or refused and is never a fallback. The one exception is the
  platform pod of a job on a route which takes it: that token is verified and stays the token value. Any other
  pod token is never a Storage credential or a token value, and no exception or log carries it. Non-Storage
  attributes are dropped for it whatever the switches say.
- `keboola_api.assertion_refuse_pods` wins over all of that: no pod token causes a call.
- The header layout of an outgoing call lives in `AssertionTransport` only.
- One exchange per `Request` object; nothing is cached across requests.
- A failure never falls back to the service's own identity or to passing the credential on.
- No `Throwable` is stored under a `Request` (PHP 8.2 never collects such an entry once trace arguments are
  recorded), and no HTTP client exception is chained to one that leaves the bundle: its request holds the
  credential.
- `ClientOptions` of the branch wrapper has no middleware option; `AssertionStorageClientOptions` adds the
  middleware through `getClientConstructOptions()` and sends credentials to the Storage origin only.

## Storage client options merging

`keboola_api.storage_client_options` values are **merged onto** the bundle-built base via
`ClientOptions::addValuesFrom()` — never reconstruct the Connection URL resolution when touching
`StorageClientApiFactory`. `StorageClientApiFactoryResolver` implements the nullable-argument behaviour
(`?StorageClientApiFactory` yields null when the request authenticated via a non-Storage scheme).

## Request mapping

`RequestMapper\ArgumentResolver` + `DataMapper` hydrate controller arguments via `cuyz/valinor-bundle`.
New mapper attributes implement `RequestMapperAttributeInterface`; the resolver discovers them generically,
so no additional DI registration is needed.

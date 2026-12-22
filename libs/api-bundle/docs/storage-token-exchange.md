# Storage API Token Exchange (Connection programmatic tokens)

With `keboola_api.assertion_enabled` on, the exchange described here does not happen: every credential is
exchanged for an assertion instead. See
[Assertions](../README.md#assertions-exchange-the-credential-once).

## Summary

This feature lets a Keboola API application (any service using `api-bundle`) accept the new
Connection **programmatic bearer tokens** (`kbc_at_*` access tokens and `kbc_pat_*` personal
access tokens) on endpoints that today require a legacy Storage API token.

Instead of routing all traffic through a central proxy (as described in the
[`auth-bridge-proxy` RFC](https://github.com/keboola/go-monorepo/blob/main/docs/rfcs/2026-05-18-auth-bridge-proxy.md)),
each service performs the exchange itself: it calls a dedicated **internal Connection
resolver endpoint**, authenticating with its own projected Kubernetes ServiceAccount JWT,
hands over the user's bearer token, and receives the matching **legacy Storage token together
with its full token detail** (the same payload as `GET /v2/storage/tokens/verify`). The
`StorageApiToken` is built directly from that single response — no follow-up Storage API call —
so existing controllers (`#[StorageApiTokenAuth]`, `#[CurrentUser] StorageApiToken`) keep
working unchanged.

The exchange is **transparent and on by default**: `#[StorageApiTokenAuth]` accepts both legacy
`X-StorageApi-Token` and programmatic `Authorization: Bearer kbc_at_/kbc_pat_` tokens. A legacy
token never triggers an exchange (only the `kbc_at_` / `kbc_pat_` prefixes do), so existing legacy
traffic is unaffected. Routes that prefer the **bearer pass-on** way opt in per route with
`#[StorageApiTokenAuth(passOnBearer: true)]` — see [Bearer pass-on](#bearer-pass-on-opt-in-second-auth-way).

> **Resolver location.** The resolver HTTP call lives in the Manage API client
> (`keboola/kbc-manage-api-php-client` `^v10.2`) as `Client::resolveStorageToken()`, because the
> endpoint is a `/manage/...` route authenticated by the service's Kubernetes ServiceAccount JWT.
> The Manage API client is a direct dependency of the bundle, so the exchange is always available;
> `StorageApiTokenFactory` calls it directly and maps its `ClientException` status codes to
> authentication errors.

## Connection resolver contract

Implemented in [keboola/connection#7403](https://github.com/keboola/connection/pull/7403),
extended in [keboola/connection#7604](https://github.com/keboola/connection/pull/7604) to return
the full token detail (`tokenDetail`) so callers no longer need a follow-up verify call.

```
POST /manage/internal/auth-bridge/resolve-storage-token
```

Request:

```http
POST /manage/internal/auth-bridge/resolve-storage-token HTTP/1.1
X-Kubernetes-Authorization: Bearer <projected service-account JWT>   # caller (the service) identity
X-Subject-Token: Bearer kbc_at_... | kbc_pat_...                      # the user token to resolve
Content-Type: application/json

{ "projectId": 123 }
```

Response `200`:

```json
{
  "storageToken": "<legacy-storage-token>",
  "projectId": 123,
  "tokenId": "12345",
  "userId": "67890",
  "expiresAt": "2026-05-18T12:30:00+00:00",
  "tokenDetail": { "id": "12345", "owner": { "id": 123, "features": ["..."] }, "...": "..." }
}
```

The bundle consumes `storageToken` and `tokenDetail` (the rest of the metadata is informational).
`tokenDetail` carries the same payload as `GET /v2/storage/tokens/verify` — Connection builds both
from the same provider, so they stay identical by construction — and is used directly as the
`StorageApiToken` token info, with `storageToken` as the token value. A response missing either
field (e.g. a Connection deploy that predates keboola/connection#7604) is rejected with `502`.

Errors:

| Status | Meaning |
| --- | --- |
| `400` | Missing / invalid `projectId`. |
| `401` | Subject token missing, malformed, expired, revoked, or otherwise invalid. |
| `403` | Subject token cannot access the project, **or** the caller is not Kubernetes-authenticated / lacks the required scope. |

The caller must present a Kubernetes ServiceAccount JWT that Connection maps to a synthetic
Manage token holding the scope `internal:auth-bridge:resolve-storage-token`.

## Request flow

```
Client ──Authorization: Bearer kbc_at_*, X-KBC-ProjectId: 123──► Service (api-bundle)
                                                                    │
  StorageApiTokenFactory::exchangeFromProgrammaticToken               │
    → Client::resolveStorageToken():                                │
    Manage API client reads SA JWT from                             │
    /var/run/secrets/.../token (re-read per call)                   │
    POST {connection}/manage/internal/auth-bridge/                  ▼
         resolve-storage-token                              Connection
    X-Kubernetes-Authorization: Bearer <SA JWT>                     │ validate subject token,
    X-Subject-Token: Bearer kbc_at_*                                │ project scope, decrypt
    { "projectId": 123 }                                   ◄────────┘ legacy Storage token
                                                                      + full tokenDetail
  => new StorageApiToken(tokenDetail, storageToken)  →  #[CurrentUser] StorageApiToken
```

The resolver returns the full token detail (features, owner, backend, ...) alongside the legacy
token — the exact payload Storage's `tokens/verify` would return — so the exchange is a single
HTTP call and yields exactly the object the legacy flow produces. There is no result caching in
v1 (see [Caching](#caching)).

## Integration

`#[StorageApiTokenAuth]` is all that is needed — the exchange is transparent and always available.

```php
#[StorageApiTokenAuth]
class MyController
{
    public function __invoke(#[CurrentUser] StorageApiToken $token): Response
    {
        // Accepts X-StorageApi-Token (legacy) OR Authorization: Bearer kbc_at_/kbc_pat_
        // (+ X-KBC-ProjectId). Both end up as a StorageApiToken backed by a legacy token.
    }
}
```

## Project id

The new programmatic tokens are not project-scoped on their own, so the request must say which
project to resolve. It is taken from the `X-KBC-ProjectId` header (matching Connection's
`BearerTokenAuthenticator::PROJECT_ID_HEADER`). A programmatic token without a valid project id is
rejected with `400`. Both auth ways use the same header.

## Bearer pass-on (opt-in second auth way)

As an alternative to the exchange, a route can opt in per route to **pass the bearer on** instead
of exchanging it:

```php
#[StorageApiTokenAuth(passOnBearer: true)]
class MyController
{
    public function __invoke(#[CurrentUser] StorageApiToken $token): Response
    {
        // Authorization: Bearer kbc_at_/kbc_pat_ (+ X-KBC-ProjectId) is verified directly
        // against Storage — no auth-bridge exchange, no resolver scope needed.
    }
}
```

The default stays the exchange (`passOnBearer: false`), so services change behavior only on the
routes that explicitly opt in.

On a pass-on route, `StorageApiTokenFactory::verifyPassOnBearer()` calls Storage's
`GET /v2/storage/tokens/verify` with the request's own credential — `Authorization: Bearer …` plus
the `X-KBC-ProjectId` header — so Connection verifies the calling credential and authorizes it in
that project's context ([keboola/connection#10101](https://github.com/keboola/connection/pull/10101)).
No auth-bridge resolver call is made, so the `internal:auth-bridge:resolve-storage-token`
ServiceAccount scope is **not** required on pass-on routes.

The resulting `StorageApiToken` differs from the exchange result in one deliberate way: it **keeps
the bearer itself as its value**, typed `AuthType::BEARER` (the exchange yields a legacy Storage token
typed `AuthType::STORAGE_TOKEN`), so a bearer is never re-sent as `X-StorageApi-Token`. It also
records the verified project id (`getVerifiedProjectId()`, also returned by `getProjectId()` on this
path) and carries the full verified token detail from Connection, including `callingCredential`
(`getCallingCredential()` / `getTokenInfo()`). Error mapping (401 → 401, disabled project → 503
`storage.maintenance`, other 503 retried, other 5xx → surfaced) is identical to the legacy
verification path.

### Outgoing clients from an authenticated token

`StorageApiToken::createRequestAuthenticator()` builds the
`Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface` matching how the request was
authenticated — a `BearerTokenAuthenticator` (`Authorization: Bearer …` + `X-KBC-ProjectId`) for a
bearer token, a raw `X-StorageApi-Token` authenticator for a legacy Storage token — so service
clients built from the token send the right scheme:

```php
$authenticator = $token->createRequestAuthenticator(); // for keboola/php-api-client-base clients
```

Conversely, `StorageApiToken::getStorageTokenValue()` is the **loud guard** for call sites that need
a raw legacy Storage token string: it returns the value for a `STORAGE_TOKEN` token and throws a
`LogicException` for a `BEARER` token, so a bearer can never be silently sent as
`X-StorageApi-Token`.

## Configuration

None. The feature is always on and uses fixed conventions:

- ServiceAccount token path: `/var/run/secrets/connection.keboola.com/serviceaccount/token`. It is
  read from the projected file on every resolver call so kubelet-rotated tokens are picked up
  automatically; a missing / empty / unreadable file surfaces as `502` when a programmatic token is
  presented.
- Project id header: `X-KBC-ProjectId` (a platform-wide constant, not per-service tunable).
- Resolver DNS: follows the service's `default_service_dns_type` configuration, same as every
  other `ServiceClient`-based call the bundle makes.

## Error mapping (resolver -> client)

| Resolver outcome | Response to the original client |
| --- | --- |
| `400` invalid / missing project id | `400` |
| `401` invalid subject token | `401` |
| `403` subject token cannot access project | `403` |
| `503` Connection in maintenance (`MaintenanceException`) | `503` |
| other `5xx` / timeout / network / SA token file error / unexpected | `502` |
| `200` but response missing `storageToken` / `tokenDetail` | `502` |

The `5xx`/`502` and `503` paths are our-side incidents (deploy, identity, Connection outage), so
they are logged at `warning` level with the `projectId` and the resolver status or maintenance
`retryAfter`. The Manage response body and the resolver response payload are never logged - they
may carry token material. Client faults (`400`/`401`/`403` from the resolver) are not logged.

**Known limitations.**

- Connection returns `401`/`403` both for subject-token problems (client fault) and for our
  ServiceAccount identity problems (deployment misconfiguration). The bundle cannot tell them apart
  from the bare status code, so it forwards `401`/`403` to the client. A ServiceAccount
  misconfiguration therefore surfaces as a blanket `401`/`403` on every request and is caught by a
  post-deploy smoke test. A richer Connection error contract would let us map our-identity failures
  to `502` instead; tracked as a future improvement.
- The `503` maintenance response does not yet forward Connection's `Retry-After` value to the
  client (the authentication failure handler builds a generic response). The value is logged for
  diagnosis; propagating it as a response header is tracked as a future improvement.

## Security

- Plaintext subject tokens and resolved legacy tokens are never logged and never placed in
  exception messages or log context (`#[SensitiveParameter]` on token arguments, fixed error
  messages and structured log context that never echo the Connection/Manage response body or the
  resolver response payload).
- The ServiceAccount JWT is read per request (rotation) and validated as non-empty.
- Resolver calls use the service's configured ServiceClient DNS (`default_service_dns_type`).
- No result caching in v1, so a revoked subject token stops working immediately.

## Caching

Not implemented in v1. Each authenticated programmatic request performs a single resolver call.
A short-lived (`(subjectTokenHash, projectId)`-keyed, 5-30 s TTL, invalidate-on-401/403) cache
could be added later, per the RFC guidance.

## Components

`Keboola\ApiBundle\Security\StorageApiToken`:

| Class | Responsibility |
| --- | --- |
| `RequestToken` | Classifies the token an incoming request carries (`RequestTokenType`: legacy Storage / OAuth / programmatic) via `tryFromRequest()`, incl. `kbc_at_` / `kbc_pat_` prefix detection. |
| `StorageApiTokenFactory` | Builds `StorageApiToken`: verifies legacy tokens against Storage API; for programmatic tokens, calls `Client::resolveStorageToken()` (exchange, default) or verifies the bearer directly with the project header (`verifyPassOnBearer()`, per-route opt-in), maps errors and builds the token from the returned detail. |
| `StorageApiTokenAuthenticator` | Extracts the token, routes `Authorization: Bearer kbc_at_/kbc_pat_` to the exchange (or the pass-on verify when the route opts in) and everything else to legacy verification, checks required features. |
| `StorageApiToken` | The authenticated token; on the pass-on path it keeps the bearer value with `AuthType::BEARER` and the verified project id, exposes `getCallingCredential()`, builds outgoing authenticators via `createRequestAuthenticator()` and guards bearer-as-storage-token misuse via `getStorageTokenValue()`. |

The resolver client is a `Keboola\ManageApi\Client` registered under
`KeboolaApiExtension::STORAGE_TOKEN_RESOLVER_CLIENT_ID`, built via
`ManageApiClientFactory::getClientForServiceAccountTokenPath()` with the fixed SA token path
(DNS follows the ServiceClient default). The projected ServiceAccount JWT is read by the Manage API client's
`KubernetesServiceAccountTokenAuthenticationStrategy`, re-read on every request so kubelet-rotated
tokens are picked up.

## Infrastructure prerequisites

These live outside `api-bundle` but are required for the exchange to work:

1. **Connection k8s-auth mapping** — every consuming service's ServiceAccount subject must be
   mapped to the `internal:auth-bridge:resolve-storage-token` scope, per stack. Without it the
   resolver returns `403`.
2. **Projected ServiceAccount token** with audience `keboola-connection` mounted at the
   fixed path (already present for services using `#[ApplicationTokenAuth]` via the SA header).
3. **Connection deployment including [keboola/connection#7604](https://github.com/keboola/connection/pull/7604)**
   — the resolver must return `tokenDetail`; older deployments cause the exchange to fail
   with `502`.
4. **Callers (UI / clients)** send `Authorization: Bearer kbc_at_/kbc_pat_` and
   `X-KBC-ProjectId` instead of a legacy Storage token.

## Testing

`Keboola\ApiBundle\Test\AuthenticatorTestTrait::setupFakeConnectionToken()` stubs the resolver
client (returning the legacy token together with its full `tokenDetail`, like the real resolver)
so controllers guarded by `#[StorageApiTokenAuth]` can be exercised with a programmatic token in
`KernelTestCase` tests without reaching Connection or Storage API.
`setupFakePassOnBearerToken()` stubs the Storage verification call for pass-on routes
(`#[StorageApiTokenAuth(passOnBearer: true)]`) instead; the test request must then carry
`Authorization: Bearer kbc_at_…` plus `X-KBC-ProjectId`.

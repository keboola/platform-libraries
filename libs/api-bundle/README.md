# Keboola API Bundle
Symfony bundle providing common functionality for Keboola API applications.

## Installation
Install the package with Composer:
```shell
composer require keboola/api-bundle
```

## Configuration
The bundle expects having `%app_name%` parameter defined in your Symfony configuration.

### Default configuration
```yaml
keboola_api:
  app_name: '%app_name%'           # application name to use in user agent
  default_service_dns_type: public # default service DNS type to use in ServiceClient, can be 'public' or 'private'
  pass_on_bearer_enabled: '%env(bool:KEBOOLA_API_PASS_ON_BEARER_ENABLED)%' # REQUIRED, no default
```

`pass_on_bearer_enabled` is the service-wide switch of the bearer pass-on auth way (see
[Bearer pass-on](#bearer-pass-on-opt-in-second-auth-way)). The bundle has no default for it: a missing
value fails the container build, and an env variable that is not set fails when the authenticator is first
created. Set it explicitly in every service (`false` keeps every route on the token exchange). `~` means `true`.

Upgrade note: with `keboola/permission-checker` locked below 3.9, a partial `composer update keboola/api-bundle` can
stop at 6.6.0, where the setting is still required. Update with `-W` or set `pass_on_bearer_enabled`.

The [assertion switch](#assertions-exchange-the-credential-once) has more keys:

```yaml
keboola_api:
  assertion_enabled: false            # default
  assertion_pods_enabled: false       # default, see Pod identities
  assertion_refuse_pods: false        # default, see Refusing every pod
  assertion_purpose: ~                # required while one of the two switches is on, no default
  assertion_exchange_timeout: 30      # seconds per exchange attempt
  assertion_exchange_deadline: 45     # seconds for one exchange over all its attempts
  assertion_renew_before_expiry: 60   # seconds; an assertion lives 5 minutes
```

### Upgrading to 7.0
`keboola_api.pass_on_bearer_enabled` is required again. A service without the value (on 6.5 or older, or on 6.8)
has to set `true` to keep passing the bearer on from routes marked `passOnBearer: true`. With `false` those routes
exchange the token like every other route, and the service needs the
`internal:auth-bridge:resolve-storage-token` ServiceAccount scope for them.

## Features
### Preconfigured ServiceClient
The bundle provides a preconfigured `ServiceClient` that can be used to resolve Keboola API URLs. By default, it is
configured to use public hostnames, but it can be reconfigured to use internal ones.

```yaml
keboola_api:
  default_service_dns_type: internal
```

#### Using ENV variables

If you need to use ENV variable to configure the `default_service_dns_type`, make sure you provide some default value,
otherwise the validation will fail with error `The value "" is not allowed for path "keboola_api.default_service_dns_type".`

```yaml
parameters:
  env(API_DNS_TYPE): internal

keboola_api:
  default_service_dns_type: '%env(API_DNS_TYPE)%'
```

### Controller authentication using attributes
To use authentication using attributes, configure firewall to use the `keboola.api_bundle.security.attribute_authenticator`:
```yaml 
security:
  firewalls:
    attribute:
        lazy: true
        stateless: true
        custom_authenticators:
          - keboola.api_bundle.security.attribute_authenticator
```

Then add any combination of authentication attributes to your controller:
```php
use Keboola\ApiBundle\Attribute\StorageApiTokenAuth;
use Keboola\ApiBundle\Security\StorageApiToken\SecurityApiToken;
use Symfony\Component\Security\Http\Attribute\CurrentUser;

#[StorageApiTokenAuth]
class Controller {
  public function __invoke(#[CurrentUser] StorageApiToken $token) 
  {
    // only requests with valid X-StorageApi-Token will be allowed
  }
}

#[StorageApiTokenAuth(features: ['feat-a', 'feat-b'])]
class Controller {
  public function __invoke(#[CurrentUser] StorageApiToken $token) 
  {
    // only requests with valid X-StorageApi-Token and project features 'feat-a' AND 'feat-b' is allowed
  }
}

#[StorageApiTokenAuth(features: ['feat-a'])]
#[StorageApiTokenAuth(features: ['feat-b'])]
class Controller {
  public function __invoke(#[CurrentUser] StorageApiToken $token) 
  {
    // only requests with valid X-StorageApi-Token and any of project features 'feat-a' OR 'feat-b' ise allowed
  }
}

#[ApplicationTokenAuth(scopes: ['something:manage'])]
#[StorageApiTokenAuth]
class Controller {
  public function __invoke(
    string $entityId,
    #[CurrentUser] TokenInterface $token,
  ) {
    // allows request with a valid Manage API token (`X-KBC-ManageApiToken`) or a Kubernetes
    // ServiceAccount JWT (`X-Kubernetes-Authorization: Bearer <jwt>`) with the 'something:manage'
    // scope, OR any valid X-StorageApi-Token — but with additional checks in controller
    $entity = $this->fetchEntity($entityId);
    if ($token instanceof StorageApiToken && $token->getProjectId() !== $entity->getProjectId()) {
      throw new AccessDeniedHttpException('...');
    }
  }
}
```

`ApplicationTokenAuth` accepts both the Manage API token header (`X-KBC-ManageApiToken`)
and the Kubernetes ServiceAccount JWT header (`X-Kubernetes-Authorization`); Connection resolves
both to a Manage token, so `scopes`/`isSuperAdmin` checks are identical regardless of which header
the request carries.

### Connection programmatic tokens (Storage token exchange)

`#[StorageApiTokenAuth]` transparently accepts the new Connection programmatic bearer tokens
(`kbc_at_*` access tokens and `kbc_pat_*` personal access tokens) in addition to the legacy
`X-StorageApi-Token`. Programmatic tokens are exchanged for a legacy Storage token via the Manage
API client's `Client::resolveStorageToken()` (which calls Connection's internal resolver endpoint),
authenticating with the service's own projected Kubernetes ServiceAccount JWT. The resolver returns
the legacy token together with its full token detail (the same payload as Storage's
`tokens/verify`), so the exchange is a single HTTP call — no follow-up Storage verification. The
result is a normal `StorageApiToken`, so controllers and `#[CurrentUser] StorageApiToken` keep
working unchanged — no controller change and no configuration switch.

Callers send `Authorization: Bearer kbc_at_…`/`kbc_pat_…` together with an `X-KBC-ProjectId` header
(the new tokens are not project-scoped on their own).

```php
#[StorageApiTokenAuth]
class MyController {
  public function __invoke(#[CurrentUser] StorageApiToken $token) {
    // accepts X-StorageApi-Token (legacy) OR Authorization: Bearer kbc_at_/kbc_pat_ (+ X-KBC-ProjectId)
  }
}
```

This requires the service's ServiceAccount to be mapped to the
`internal:auth-bridge:resolve-storage-token` scope in Connection's Kubernetes-auth config. See
[docs/storage-token-exchange.md](docs/storage-token-exchange.md) for the full design, the resolver
contract, error mapping, and infrastructure prerequisites.

**Custom-role tokens — two distinct 403 codes.** An identity that acts through custom roles only can be
refused on two different paths, and each path has its own stable code:

- **Programmatic exchange** (a `kbc_at_*`/`kbc_pat_*` token resolved through the auth bridge): when the
  calling service does not hold the scope for the token of the role, Connection refuses the resolve and
  the bundle forwards that refusal as `403` with `context.errorCode` =
  `manage.authBridge.roleTokenScopeRequired` (fixed message — the Connection response body is never echoed).
  A pass-on bearer (`passOnBearer: true`) does not go through that check: `tokens/verify` authenticates such
  an identity as itself, with `isCustomRoleToken`, so a service which does not serve it has to refuse it
  itself, as below.
- **Verify path and service-level checks** (legacy `X-StorageApi-Token`, OAuth bearer, or any route where
  the service runs `Keboola\PermissionChecker\Check\CustomRole\RefuseCustomRoleToken` from
  `keboola/permission-checker`): the check throws
  `PermissionDeniedException::customRoleTokenNotSupported()`, whose `getReason()` is
  `customRoleTokenNotSupported`; the service maps that reason to its own `403` response.

Both codes mean "this token acts through custom roles and is not accepted here" — the first because the
service lacks the auth-bridge scope for the role's Storage token, the second because the service
explicitly refuses the token. Service PRs should map both codes.

#### Pod identities

A Kubernetes pod holds a token of its own, a ServiceAccount JWT. The bundle knows it by the `sub` claim, which
it reads without checking the signature. A value which holds such a token counts as one too: a list, or a token
with something appended (any three neighbouring parts of the value, split at dots and commas). It is taken as
`Authorization: Bearer` only, and it reaches the controller as described here. The one case where it is used as a
Storage credential is the platform pod of a job on a route which takes it.

| Route | Switches | Data app pod | Platform container of a job | Any other pod |
|---|---|---|---|---|
| `#[StorageApiTokenAuth]` | both off | `403` | `403` | `403` |
| `#[StorageApiTokenAuth]` | one on | exchanged for an assertion | refused by the exchange, `403` | the same |
| `acceptJobPlatformPod: true` | both off | `403` | the token of the pod | `403` |
| `acceptJobPlatformPod: true` | one on | exchanged for an assertion | the token of the pod | `403` |

Such a `403` has `context.errorCode` `auth.podIdentityRefused`. The same token in `X-StorageApi-Token`, or in
`Authorization` without `Bearer`, is refused like that without any call. A request with the token of a pod never
falls back to `#[ApplicationTokenAuth]`.

A route which the platform containers of a job have to call opts in:

```php
#[StorageApiTokenAuth(acceptJobPlatformPod: true)]
```

There the token is first verified at `tokens/verify`, whose answer names the kind of the pod in
`principalKind`: `jobPlatformPod` stays the value of the `StorageApiToken`, `appPod` goes to the exchange, any
other kind gets `403` and an answer without the field `401`. An answer with `principalKind` to any other
credential is refused with `403` `auth.podIdentityRefused` as well.

The platform pod of a job needs no `X-KBC-ProjectId`. A header which is sent has to name the project of its token:
another project gets `403`, a value which is no project id `400`.

Because that verification comes first, and Storage does not say why it refuses, a `401` or `403` there with a
switch on asks the exchange once: `auth.podTokenExpired` and `auth.podIdentityEnded` are the answer then, as on
any other route. Whatever else the exchange says, the refusal of Storage stands, without a pod error code. On a
controller with another `#[StorageApiTokenAuth]` attribute beside this one, the answer is the one of the
attribute tried last.

##### Data app pods

Two switches send the token of a data app pod to the [assertion exchange](#assertions-exchange-the-credential-once):

- `assertion_pods_enabled: true` sends nothing else there. Every other credential is handled as with the switch
  off. An assertion received from another service is verified as under the full switch.
- `assertion_enabled: true` exchanges every credential, pods included.

Both need `assertion_purpose` and the grants listed under Assertions. From the exchange on, the request works
with the assertion as any other: `getTokenValue()` is the assertion, never the token of the pod. **A service
which stores the token of the request, for a job or a schedule, must not turn either switch on**: the assertion
lives minutes. A service which apps must not use sets `assertion_refuse_pods`.

An app sends one credential only, the token of its pod: with `X-StorageApi-Token` beside it the pod token
decides and the other is ignored.

The exchange names no project, Connection takes it from the record of the app. An `X-KBC-ProjectId` header,
when the app sends one, has to name that project (`403` otherwise).

| Answer of the exchange | Answer of the service |
|---|---|
| `401` `auth.podTokenExpired` | `401` `auth.podTokenExpired`: the app reads its token again |
| `403` `auth.podIdentityEnded` (record revoked, app deleted, account disabled) | `403` `auth.podIdentityEnded` |
| any other `400`, `401` or `403` | `403` `auth.podIdentityRefused`; the status and code of Connection are logged |
| `503`, other failures | `503`, `502` |

A long request renews its assertion with the token of the pod it came with. Once that token has expired, the
next use of the `StorageApiToken` throws an `HttpException` with status `401` and `context.errorCode`
`auth.podTokenExpired`, and every later use throws the same.

##### Refusing every pod

`assertion_refuse_pods: true` wins over everything above: the token of every pod gets `403`
`auth.podIdentityRefused` before any call, on `acceptJobPlatformPod` routes too. Every other credential is handled
as the switches say, so a service which apps must not use can still turn `assertion_enabled` on. Together with
`assertion_pods_enabled` it contradicts itself: the container does not build, or with env values the
authenticator is not created.

**Known limit:** it looks at the token of a pod only. An assertion of an app account, sent on by another service,
cannot be told apart from any other assertion and is accepted. Services do not forward app requests to the
sandboxes service today.

##### What an app account is not

The token detail of an app pod has `isCustomRoleToken: true` and no `admin`: there is no person behind it. A
service which assumes one has to be checked before it turns a switch on:

| `StorageApiToken` | For an app account |
|---|---|
| `getUserIdentifier()`, `getTokenDesc()` | the id and description of the token, as usual |
| `getUserId()` | `''`, with a PHP warning about the missing `admin` key |
| `getSamlUserId()`, `getRole()` | `null` |
| `getRoles()` | `[]` |
| `isAdminToken()` | `false` |
| `isCustomRoleToken()` | `true` |

There is no admin id, e-mail or name of a person to record as the author. `keboola/permission-checker` sees
`Role::NONE`:

| Check | Without `protected-default-branch` | With it |
|---|---|---|
| `JobQueue\CanRunJob` | with a grant of the component, see below | also needs `canCreateJobs` |
| `RunnerSyncApi\CanRunAction` | with a grant of the component, see below | refused |
| `RunnerSyncApi\CanResolveConfigVariables` | with grants of both components, see below | the same |
| `EditorService\CanModifySessions` | allowed | refused |
| `Notification\CanModifySubscriptions`, `OAuth\CanCreateAuthorization` | see below | refused |
| `Scheduler\CanMigrateSchedules` | see below | refused |
| `Scheduler\CanViewSchedules`, `SandboxesService\CanManageApp` (own project) | allowed | allowed |
| `Scheduler\CanModifySchedules`, `Vault\CanModifyVariable`, `OAuth\CanModifyAuthorization` | refused | refused |
| `SandboxesService\CanManageAppRepoCredentials`, `CustomRole\RefuseCustomRoleToken` | refused | refused |

The token detail of an account without any component grant has no `componentAccess`.
`keboola/permission-checker` up to 3.7.0 reads that as no restriction, so for such an account the component
condition of the three checks above holds for every component. Their other conditions, those of
`protected-default-branch` among them, still apply. A later version reads it as no component for a custom-role
token.

Without `protected-default-branch`, the answer of `CanModifySubscriptions`, `CanCreateAuthorization` and
`CanMigrateSchedules` depends on the installed `keboola/permission-checker`: a version with the refusal reason
`customRoleTokenWithoutRole` refuses an app account, one without it lets the account in.

#### Bearer pass-on (opt-in second auth way)

A route can instead opt in to **passing the bearer on** — no auth-bridge exchange — with
`passOnBearer: true`:

```php
#[StorageApiTokenAuth(passOnBearer: true)]
class MyController {
  public function __invoke(#[CurrentUser] StorageApiToken $token) {
    // Authorization: Bearer kbc_at_…/kbc_pat_… (+ X-KBC-ProjectId) is verified directly via
    // GET /v2/storage/tokens/verify; the token keeps the bearer value with AuthType::BEARER
    // and the verified project id (getVerifiedProjectId()), plus the Connection-verified
    // callingCredential (getCallingCredential()).
  }
}
```

The default (`passOnBearer: false`) keeps the exchange path, so existing routes are unchanged
until they opt in per route. A route that opts in passes the bearer on only while
`keboola_api.pass_on_bearer_enabled` is `true`; with `false` every opted-in route exchanges the token
exactly like a route without the flag. Pass-on routes do not need the
`internal:auth-bridge:resolve-storage-token` ServiceAccount scope.

Two helpers on the authenticated `StorageApiToken` support outgoing calls and guard against
misuse: `createRequestAuthenticator()` builds the
`Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface` matching the token's scheme
(`BearerTokenAuthenticator` with `X-KBC-ProjectId` for a bearer, raw `X-StorageApi-Token`
authenticator for a legacy Storage token), and `getStorageTokenValue()` throws a `LogicException`
when called on a `BEARER` token, so a bearer is never silently sent as `X-StorageApi-Token`.

#### Assertions (exchange the credential once)

With `assertion_enabled: true` a service exchanges every credential from outside the platform (session
token, PAT, OAuth token, Storage token) for an assertion, once per request, and works only with the
assertion. The switch covers every `#[StorageApiTokenAuth]` route and takes precedence
over `passOnBearer`, except for the platform pod of a job (see [Pod identities](#pod-identities)). It is off by
default, and `assertion_pods_enabled` applies the same to data app pods alone. **Do not switch it on in production, and not before Connection
on the stack serves the exchange.**

Connection has to grant the service's ServiceAccount `internal:auth-bridge:assertion-exchange-credential`
(to exchange a credential; only for a service where requests from outside enter) and `storage:assertion:act`
(to send an assertion, and to replace one during a long request). `assertion_purpose` says which entry service this is: `aiService`, `billingApi`,
`editorService`, `jobQueue`, `mcpServer`, `metastore`, `notificationService`, `oauthService`, `queryService`,
`runnerSyncApi`, `sandboxesService`, `sapiImporter`, `scheduler`, `stream` or `vault`.

Incoming request:

- **A credential from outside** (for the token of a pod see [Pod identities](#pod-identities)) goes to `POST /manage/internal/auth-bridge/assertions/exchange` as
  `X-Subject-Token`, with the service's ServiceAccount identity, the client IP and `assertion_purpose`. The
  project comes from `X-KBC-ProjectId`; without the header Connection takes it from the credential and
  answers `400` with `context.errorCode` `manage.assertion.projectRequired` when the credential is not bound
  to one project.
- **An assertion** (`Authorization: Bearer kbc_txn_…`) is accepted only with `X-Kubernetes-Authorization`
  of a service that holds `storage:assertion:act`, and `X-KBC-ProjectId`. It is verified at
  `tokens/verify` with this service's own identity.

The controller gets a `StorageApiToken` of type `BEARER` whose value is the assertion. A refused exchange
or verification ends the request: a route that also has `#[ApplicationTokenAuth]` does not fall back to the
identity of the calling service.

Outgoing calls:

- **Storage API**: use `StorageClientApiFactory`. Its clients send the assertion, the project, the service
  identity with every request. A client built by hand from the token value is refused by
  the receiver.
- **Other services**: use `$token->createRequestAuthenticator()`.
- `getTokenValue()` returns the current assertion, which changes during a long request. Do not store it,
  and do not pass it where a Storage token is expected.

A request that outlives its assertion gets a new one before the old one ends: the service that holds the
credential exchanges it again, a service further down exchanges the assertion and keeps its purpose (the
assertion of an authority is not exchanged, it is used until it ends). The renewal happens on the
next outgoing call, so a service that makes no call for longer than the remaining lifetime is refused.
A refused renewal throws an `HttpException` and every later use of the token throws the same.

An exchange which Connection does not answer, or answers with `500`, `502` or `504`, is tried up to
`auth.client_options.backoff_max_tries` more times. Each attempt is limited to `assertion_exchange_timeout` and
all of them together, with the waits between them, to `assertion_exchange_deadline`; keep that below the request
timeout in front of the service. A retried attempt which did reach Connection has issued, and audited, an
assertion of its own.

The client IP, sent with the exchange of an outside credential only, is `Request::getClientIp()`, so configure
the trusted proxies of the service: without them
Connection sees the address of the proxy and refuses a PAT with an IP allowlist.

Connection does not decide on data the service keeps itself. Decide from the token (role, permissions,
`keboola/permission-checker`) and test that a read-only token is refused. In functional tests use
`setupFakeAssertionExchange()`, which also serves
the token of a data app pod while `assertion_pods_enabled` is on.

To use individual authentication attributes, you need to install appropriate client package:
* to use `StorageApiTokenAuth`, install `keboola/storage-api-client`

`ApplicationTokenAuth` and the Storage token exchange rely on `keboola/kbc-manage-api-php-client`,
which the bundle requires directly, so no extra installation is needed.

> [!NOTE]
> If you forget to install appropriate client, you will get exception like
> `Service "Keboola\ApiBundle\Attribute\ApplicationTokenAuth" not found: the container inside "Symfony\Component\DependencyInjection\Argument\ServiceLocator" is a smaller service locator`

## Asking Connection whether an action is allowed

```yaml
keboola_api:
  authz_check_enabled: true            # default false
  authz_check_timeout: 5.0             # seconds, when the answer decides
  authz_check_compare_timeout: 0.5     # seconds, when the answer is only compared
```

With the switch on, the `PermissionChecker` service asks Connection (`POST /manage/internal/authz/check`) in projects
past the legacy stage, as described in the
[permission-checker README](../permission-checker/README.md#asking-connection). Off, the rule of each check decides.

- The service needs the right to ask: a ServiceAccount Connection knows, with the scope `internal:authz:check` and
  the actions it may ask about.
- Connection is asked about what the client sent: its session token, personal access token, Storage token or
  assertion, never a Storage token one of them was exchanged for. For a pod it is the assertion obtained for it; a
  pod whose token is used directly gets no answer.
- The address of the user is `Request::getClientIp()`, so trusted proxies have to be configured.
- A decision is tried twice, a comparison once. In a project in comparison only, the request of the client waits for
  its comparisons, together at most `authz_check_compare_timeout`; when that time is used up, the rest of the request
  is not compared and one warning says so.
- For an assertion received from another service no `clientIp` is sent: the address of that request is the one of
  the service, not of the user.
- A comparison uses the assertion as it is. When the answer decides, an assertion near its end is renewed first; a
  renewal which fails is a 401 or a 503, never a 403.
- With the switch on, every service of the container whose class is `PermissionChecker` or extends it gets the
  client, also one the service registers itself. The container build fails for one which cannot take it (own
  factory, own client, own constructor, synthetic) and when there is none.
- Not seen, so such a checker decides by its rules and nothing says so: one created with `new` in code, one a factory
  builds under a definition which declares an interface or another class, an inline definition in PHP
  configuration, and a synthetic service without a class.
- A message handler or a command has no incoming request, so there is nothing to ask about: in a project where the
  answer decides, a check there is always a 503, and in comparison only the rule decides. Before a service turns the
  switch on, find the workers and commands which call something that checks permissions.
- `authz_check_enabled` may be an environment variable (`%env(bool:...)%` or `%env(...)%`). A value which is not a
  boolean (`true`, `false`, `1`, `0`, `on`, `off`, `yes`, `no`, empty) is refused with an error: the `bool`
  processor of Symfony, which reads a typo as `false`, is not used for this setting.

## Request mapping

Type-hint a payload object on a controller argument and annotate it with
`#[RequestPayloadObject]` (request body) or `#[RequestQueryObject]` (query string). The bundle maps
and validates the request with Valinor + the Symfony validator, and reports every failing field
individually in the error `context` as `{path, message}`.

```php
public function __invoke(
    #[RequestPayloadObject] CreateThingPayload $payload,
    #[RequestQueryObject] ListFilters $filters,
): Response {
}
```

Both attributes accept `allowExtraKeys` (default `true`) to control whether unknown keys are
rejected.

### Form-encoded payloads

`#[RequestPayloadObject]` expects `application/json` by default. Endpoints that receive
`application/x-www-form-urlencoded` (or `multipart/form-data`) declare it with `format`:

```php
public function __invoke(
    #[RequestPayloadObject(format: PayloadFormat::Form)] AuthorizePayload $payload,
): Response {
}
```

Form payloads are read from the request parameters rather than the raw body, and are mapped with
casting enabled because form values are always strings. A request whose content type does not match
the declared format is rejected with `406 Not Acceptable`.

### Mapping wire keys that aren't valid property names

Some payload fields arrive under a key that cannot be a PHP property — most commonly the Keboola
`#` prefix marking an encrypted value. Annotate the property with `#[RequestKey]`:

```php
final readonly class CreateCredentialsPayload
{
    public function __construct(
        #[RequestKey('#data')]
        public string $data,
    ) {
    }
}
```

Validation errors are reported under the wire key (`#data`), not the property name. A value sent
directly under the property name (`data` here) is ignored — only the declared wire key may populate
the property, so the result never depends on the order of keys in the request.

`#[RequestKey]` applies to **top-level payload properties only**. Declaring it on a nested payload
object, or declaring the same wire key on two properties, is a configuration error and throws
`RequestMapperException`.

## Storage API client

When `#[StorageApiTokenAuth]` is enabled, type-hint
`Keboola\ApiBundle\StorageApiClient\StorageClientApiFactory` on a controller argument; the bundle
injects a factory already bound to the current request and the resolved `StorageApiToken`. It uses
the token resolved by the authenticator, so it works for programmatic (`kbc_pat_*` / `kbc_at_*`)
tokens too, and shares the same base `ClientOptions` the bundle uses internally to verify the
incoming token — no external Storage client factory needs to be registered by the consuming app.

The base options are preconfigured by the bundle: the Connection (Storage API) URL from the
`ServiceClient`, the shared logger, and the configured `app_name` as user agent. The run id comes
from the request's `X-KBC-RunId` header, then an optional configured generator (see
[Customizing the run id](#customizing-the-run-id)), then a generated `run-*` value; branch / backend
come from an optional per-call `ClientOptions`.

The client uses the auth type the request was authenticated with: a legacy or exchanged Storage
token is sent as `X-StorageApi-Token`, while an OAuth token (`Authorization: Bearer …`) is sent with
the bearer scheme. `StorageApiToken::getTokenType()` exposes it (`AuthType::STORAGE_TOKEN` /
`AuthType::BEARER`) so a token value carried as a bearer token is not mistaken for a Storage token
if you build a client yourself.

```php
#[StorageApiTokenAuth]
public function __invoke(StorageClientApiFactory $storage)
{
    $client = $storage->createClientWrapper()->getBasicClient();

    // branch-aware / per-call overrides:
    // $wrapper = $storage->createClientWrapper(new ClientOptions(branchId: $branchId));
}
```

On a controller that may authenticate through another attribute too (e.g.
`#[ApplicationTokenAuth]` alongside `#[StorageApiTokenAuth]` — they are OR'd), the request can be
authenticated without a Storage token. Make the argument nullable to receive `null` in that case;
a required (non-nullable) argument throws when no Storage token is present:

```php
#[ApplicationTokenAuth(scopes: ['something:manage'])]
#[StorageApiTokenAuth]
public function __invoke(?StorageClientApiFactory $storage)
{
    $client = $storage?->createClientWrapper()->getBasicClient(); // null when authenticated via Manage token
}
```

### Configuring the base client options

The base `ClientOptions` (Connection URL, `@logger`, `app_name` user agent) can be tuned with the
optional `storage_client_options` node. Values are **merged onto** the bundle-built base — you never
have to reproduce the Connection URL resolution.

The bundle sets no `backoff_max_tries` here, so an unconfigured controller-facing client keeps
`Keboola\StorageApi\Client`'s own default of `11`. Authentication is defaulted separately — see
below.

Set individual options (only YAML-expressible options are supported here):

```yaml
keboola_api:
  storage_client_options:
    backoff_max_tries: 10
    aws_retries: 5
    aws_debug: false
    retry_on_maintenance: true
    use_branch_storage: false
    user_agent: my-service/1.0
    logger: monolog.logger.storage_api   # a service id for a PSR LoggerInterface
```

Or reference a fully-custom `ClientOptions` service — the only way to set options that cannot be
expressed in YAML (`jobPollRetryDelay` closure, `BackendConfiguration`):

```yaml
keboola_api:
  storage_client_options: app.storage_client_options   # service id
```

```php
// services.php
$services->set('app.storage_client_options', ClientOptions::class)
    ->args([
        '$backoffMaxTries' => 10,
        '$jobPollRetryDelay' => /* Closure */,
    ]);
```

The service's non-null values are merged over the bundle base via `ClientOptions::addValuesFrom()`.
The `service` (string) form and the individual options are mutually exclusive.

### Tuning authentication separately

Everything above configures the clients your controllers use. Authentication has different needs:
verifying a token is a small GET that should fail fast, while an application call may be a table
import worth waiting for. The `auth` node applies only to the clients that authenticate a request —
Storage token verification and the Manage token exchange / application-token check.

**`auth.client_options.backoff_max_tries` defaults to `3`**, which caps the *sleep between retries*
at `1 + 2 + 4 = 7` s. Left to the underlying clients that sleep would be 11 tries for Storage
(2047 s, 34 min) and 10 for Manage (1023 s) — long enough for one Connection blip to hold a worker
for the whole ladder. This setting does not bound the attempts themselves: the per-request timeout
is unchanged (7200 s for Storage, none for Manage), so a single hanging connection can still hold a
worker. Override it if you need to:

```yaml
keboola_api:
  storage_client_options:
    backoff_max_tries: 11   # patient: the app's own Storage calls
  auth:
    client_options:
      backoff_max_tries: 2  # impatient: token verification (default 3)
```

For the Storage client the auth value is layered on top of `storage_client_options`, so anything you
set there still applies unless `auth` overrides it. The Manage client has no equivalent base node,
so `auth.client_options` is its only configuration. `0` disables authentication retries entirely.

Only settings that behave identically on both clients are accepted here.

**Storage `503` during token verification.** `Keboola\StorageApi\Client` turns every `503` into
`MaintenanceException`, so authentication looks at the body `code`:

- `manage.project.disabled` (a disabled project, `Project "X" (123) is disabled. - delayed payment`):
  not retried. Authentication answers at once, logs at `warning`, and forwards Storage's `Retry-After`
  header when it is set:

  ```json
  {"error": "<Storage error>", "code": 503, "status": "error", "context": {"errorCode": "storage.maintenance"}}
  ```

- any other `503` (for example from a load balancer in front of Storage): retried with the same
  exponential backoff and `backoff_max_tries` as other `5xx`. When the retries run out, the
  `MaintenanceException` is rethrown unchanged. A received
  [assertion](#assertions-exchange-the-credential-once) is the exception: its refusal is a `503` with
  `context.errorCode` `storage.maintenance`, a fixed message and Storage's `Retry-After` when it is set.

When a controller has several auth attributes, a later attribute whose credential is missing does
not replace an earlier error that has a `5xx` code.

`ManageApiClientFactory` stays autowirable under its class name and **keeps
`Keboola\ManageApi\Client`'s own retry default** — the `auth` node never reaches it, so your own
privileged Manage calls are unaffected by this setting.

The bundle's authentication clients use a *separate* instance of that factory, registered under
`KeboolaApiExtension::AUTH_MANAGE_CLIENT_FACTORY_ID`. If you stub authentication in a functional test
by hand rather than through `AuthenticatorTestTrait`, replace **that** id — replacing
`ManageApiClientFactory::class` will not affect the authentication path, and your test will make a
real Manage API call instead.

### Customizing the run id

By default the Storage run id is the request's `X-KBC-RunId` header, falling back to a generated
`run-*` value. To generate it yourself when the header is absent, register a
`Closure(ClientOptions): string` service and point the `storage_client_options.run_id_generator`
knob at it:

```yaml
keboola_api:
  storage_client_options:
    run_id_generator: app.storage_run_id_generator   # service id
```

```php
// services.php — a Closure isn't directly constructible, so expose it from a factory.
$services->set('app.storage_run_id_generator', Closure::class)
    ->factory([RunIdGeneratorFactory::class, 'create']);   // returns fn(ClientOptions $o): string
```

The closure receives the resolved per-call `ClientOptions` and must return the run id; the
`X-KBC-RunId` header still wins when present. This replaces setting a `runIdGenerator` on a custom
`ClientOptions` service, which the Storage client wrapper no longer supports.

`run_id_generator` is grouped under `storage_client_options` for cohesion but is passed to the
client factory rather than merged into `ClientOptions`, so — unlike the other keys — it may be
combined with the `service` form:

```yaml
keboola_api:
  storage_client_options:
    service: app.storage_client_options       # custom ClientOptions (jobPollRetryDelay, …)
    run_id_generator: app.storage_run_id_generator
```

## Testing controllers

`Keboola\ApiBundle\Test\AuthenticatorTestTrait` stubs the authenticators in functional
(`WebTestCase`) tests so guarded controllers can be exercised without reaching real
Storage/Manage APIs. It provides these helpers:

| Helper | Stubs auth for | Returns |
| --- | --- | --- |
| `setupFakeStorageApiToken(tokenString?, projectId, features, adminId?)` | `#[StorageApiTokenAuth]` via legacy `X-StorageApi-Token` (resolves to an `AuthType::STORAGE_TOKEN` token) | `StorageApiToken` |
| `setupFakeOAuthToken(tokenString?, projectId, features, adminId?)` | `#[StorageApiTokenAuth]` via an OAuth `Authorization: Bearer` token (resolves to an `AuthType::BEARER` token) | `StorageApiToken` |
| `setupFakeConnectionToken(projectId, features, tokenString?, adminId?)` | `#[StorageApiTokenAuth]` via a `kbc_at_`/`kbc_pat_` programmatic token (stubs the exchange resolver client) | `StorageApiToken` |
| `setupFakePassOnBearerToken(projectId, features, tokenString?, adminId?)` | `#[StorageApiTokenAuth(passOnBearer: true)]` via a `kbc_at_`/`kbc_pat_` bearer (stubs the Storage verify call; send `Authorization: Bearer …` + `X-KBC-ProjectId`) | `StorageApiToken` |
| `setupFakeAssertionExchange(projectId, features, adminId?, role?)` | `#[StorageApiTokenAuth]` with `assertion_enabled` on for any credential, with `assertion_pods_enabled` for an app pod | `ExchangedAssertion` |
| `setupFakeManageApiToken(tokenString, scopes, features)` | `#[ApplicationTokenAuth]` (both the `X-KBC-ManageApiToken` header and the Kubernetes ServiceAccount JWT) | `void` |
| `bootCleanClient()` | — boots a fresh, reboot-disabled `KernelBrowser` on a clean container | `KernelBrowser` |

> [!IMPORTANT]
> `setupFakeStorageApiToken()` / `setupFakeOAuthToken()` only stub token *verification* — the
> resolved `AuthType` is derived by the authenticator from the request headers, exactly as in
> production. Send the matching scheme on the request under test: `X-StorageApi-Token: …` for
> `setupFakeStorageApiToken()` and `Authorization: Bearer …` for `setupFakeOAuthToken()`.

### Why `bootCleanClient()`

The `setupFake*Token()` helpers replace services in the test container via
`getContainer()->set(...)`. That only works while those services are **not yet initialized**: a
`#[StorageApiTokenAuth]` request initializes the bundle's Manage client factory (it backs the
programmatic-token exchange resolver), and an initialized service can no longer be replaced. So whenever a request has
already run in the test — or you simply want a guaranteed-clean container — call
`self::bootCleanClient()` first. It boots a fresh kernel, disables client reboot, and returns the
`KernelBrowser` to use for the request.

> [!IMPORTANT]
> `bootCleanClient()` **reboots the kernel**, discarding the previous container. Call it before
> **every** `getContainer()->set(...)` the test relies on — including your own app-specific service
> mocks, not just the `setupFake*Token()` helpers. Mocks registered *before* `bootCleanClient()` are
> thrown away by the reboot and will not be seen by the request.

Recommended order: **seed the database → `bootCleanClient()` → register service mocks →
`setupFake*Token()` → request.**

### Requirements

- The test case must extend Symfony's `WebTestCase` (`bootCleanClient()` uses `bootKernel()` /
  `getClient()` / the `test.client` service).
- `symfony/browser-kit` must be installed (dev dependency) for the `KernelBrowser` client.

### Example

```php
use Keboola\ApiBundle\Test\AuthenticatorTestTrait;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

class MyActionTest extends WebTestCase
{
    use AuthenticatorTestTrait;

    public function testUnauthorized(): void
    {
        // A request that doesn't fake a token can use the standard client.
        $client = static::createClient();
        $client->request('GET', '/my-endpoint');

        self::assertResponseStatusCodeSame(401);
    }

    public function testAuthorized(): void
    {
        self::setupDatabase([$entity]);          // 1) seed state the controller reads

        $client = self::bootCleanClient();       // 2) clean container BEFORE any ->set()

        $myService = $this->createMock(MyService::class);
        self::getContainer()->set(MyService::class, $myService);   // 3) app service mocks

        $token = $this->setupFakeStorageApiToken( // 4) stub the authenticator
            projectId: '123',
            features: ['my-feature'],
        );

        $client->request('GET', '/my-endpoint', server: [   // 5) authenticated request
            'HTTP_X_STORAGEAPI_TOKEN' => $token->getTokenValue(),
        ]);

        self::assertResponseIsSuccessful();
    }
}
```

Swap `setupFakeStorageApiToken()` for `setupFakeConnectionToken()` (programmatic token) or
`setupFakeManageApiToken()` (`#[ApplicationTokenAuth]`) depending on the attribute under test; the
clean-client ordering is the same for all three.

## License

MIT licensed, see [LICENSE](./LICENSE) file.

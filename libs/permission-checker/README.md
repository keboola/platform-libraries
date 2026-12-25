# Permission Checker

Generic permissions checker that centralizes all permission checks in one place.

## Usage
Library provides `Keboola\PermissionChecker\StorageApiTokenInterface` interface that is expected to be implemented by
caller (or provided by some other compatible library). The token is then passed to `Keboola\PermissionChecker\PermissionChecker`
along with concrete checker for the action to be validated.

If the check passes, script execution continues normally. If the check fails, `Keboola\PermissionChecker\Exception\PermissionException`
is thrown with a message that describes the reason of the failure and is safe to be presented to a user.

```php
use Keboola\PermissionChecker\PermissionChecker;
use Keboola\PersmissionChecker\Checker\JobQueue\CanRunJob;

$storageToken = new MyStorageApiClass(...)

$checker = new PermissionChecker();
$checker->checkPermissions($storageToken, new CanRunJob(BranchType::DEFAULT, 'keboola.component-id'));
```

## Asking Connection
A role of a user is a list of rights which only Connection can evaluate. With a client the library asks it:

```php
$checker = new PermissionChecker($authzClient, $logger); // $authzClient implements Authz\AuthzClientInterface
$checker->checkPermissions($storageToken, new CanModifyVariable($branchType, VariableOperation::UPDATE, $branchId));
```

The features of the project say who decides:

| Project feature | Who decides |
|---|---|
| none of those below | the rule of the check, Connection is not asked |
| `authz-shadow` | the rule of the check; Connection is asked too and a difference is logged |
| `authz-compatible`, `authz-fine-grained`, `authz-legacy-retired` | the answer of Connection |

- When the answer decides, it replaces the rule, except the tests no right of a role says (see
  `Authz\ConditionalServiceActionCheckInterface` below). A refusal is `PermissionDeniedException` with `getReason()`
  `deniedByAuthorization`. The rule is never the fallback: without an answer the check throws
  `AuthzUnavailableException` (503), and for a credential Connection does not accept
  `AuthzSubjectInvalidException` (401). Neither of the two is a `PermissionDeniedException`.
- In `authz-shadow` nothing of the comparison reaches the caller: an error of building the question or of the call is
  only logged, with no message of the error, and a logger which throws is ignored. A client which skips a comparison
  on purpose throws `AuthzComparisonSkippedException`, which is not logged again.
- When the answer should decide and a check which Connection can answer was not given what the question needs, the
  check throws `AuthzUnavailableException` (503) and the checker logs its class, on every call. A case Connection
  cannot decide takes a check class which does not implement `Authz\ServiceActionCheckInterface`.
- An answer need not name the branch and the component of a check. One which names another than was asked is no
  answer.
- Only a check which implements `Authz\ServiceActionCheckInterface` is asked about. Every other check keeps its
  rule. At present:

  | Check | Given | Action |
  |---|---|---|
  | `Vault\CanModifyVariable` | operation and branch | `vault:variable:create`, `update`, `delete` |
  | `Scheduler\CanModifySchedules` | `Authz\ScheduleOperation` | `scheduler:schedule:create`, `update`, `delete` |
  | `Scheduler\CanViewSchedules` | nothing more | `scheduler:schedule:list` |
  | `Scheduler\CanMigrateSchedules` | nothing more | `scheduler:schedule:migrate` |
  | `OAuth\CanCreateAuthorization` | component and branch | `oauth:credential:create` |
  | `OAuth\CanStoreAuthorization` | component and branch | `oauth:credential:create` |
  | `OAuth\CanModifyAuthorization` | component and branch | `oauth:credential:delete` |
  | `Notification\CanViewSubscriptions` | nothing more | `notification:subscription:list` |
  | `Notification\CanModifySubscriptions` | `Authz\SubscriptionOperation` and branch | `notification:subscription:create`, `delete` |
  | `JobQueue\CanRunJob` | `Authz\JobOperation` and branch | `queue:job:run`, `queue:job:cancel` |
  | `RunnerSyncApi\CanRunAction` | branch | `sync-actions:action:run` |
  | `EditorService\CanModifySessions` | branch id | `editor:session:manage` |
  | `EditorService\CanReadSessionCredentials` | branch id | `editor:session:manage` |
  | `SandboxesService\CanAccessApps` | one or more `Authz\AppAction` | the given `sandboxes:app:*` actions |
  | `SandboxesService\CanManageAppRepoCredentialsByConnection` | app id and project | `sandboxes:app:credential:manage` |

- `EditorService\CanReadSessionCredentials` has no rule: where the rules decide, it lets everybody through.
- `SandboxesService\CanAccessApps` has no rule: where the rules decide, it lets everybody through.
- `OAuth\CanStoreAuthorization`: where the rules decide, it refuses the `readOnly` role only.
- `SandboxesService\CanManageAppRepoCredentialsByConnection` also needs the app to be of the project of the token
  (`SandboxesService\CanManageApp`), which is tested in every stage, before Connection is asked.
- `JobQueue\CanRunJob` also needs the project feature `queuev2` (`JobQueue\HasQueueFeature`). It is tested in every
  stage, before Connection is asked: a check names such tests through `Authz\ConditionalServiceActionCheckInterface`.
  A check which fails one of them is not asked about, in `authz-shadow` neither.
- For `JobOperation::CANCEL` give `JobQueue\CanRunJob` the branch stored in the job, never a value of the request.
  Unless it is the default branch, the question carries `storedBranch`, so Connection counts an id it no longer knows
  as a development branch and the job of a deleted branch can still be cancelled.
- `checkAllPermissions()` asks about several checks in one call and passes only when all of them do.
- Without a client, as in `new PermissionChecker()`, the rule of the check decides in every project.

## Components of a token
Connection leaves `componentAccess` out of a token detail that grants no component. For a custom-role token
(`isCustomRoleToken`) the checks read that as no component, for any other token as no restriction.

## Refusing a custom-role token
A token with `isCustomRoleToken` belongs to an identity that acts through custom roles only. A service that does not
yet honour the narrower reach of such a token runs `Keboola\PermissionChecker\Check\CustomRole\RefuseCustomRoleToken`
first. It throws `PermissionDeniedException::customRoleTokenNotSupported()` (HTTP 403) whose `getReason()` is
`customRoleTokenNotSupported`, so every service answers the same way. Other tokens pass unchanged.

## An identity of custom roles only in the checks
A token with `isCustomRoleToken` and no role, of a person with custom roles only or of a data app, is refused by
these checks in every project:

- `Scheduler\CanMigrateSchedules`
- `Notification\CanModifySubscriptions`
- `OAuth\CanCreateAuthorization`

The `PermissionDeniedException` has `getReason()` `customRoleTokenWithoutRole`. A token without a role which is not
marked, such as a machine-created project token, is allowed by `CanMigrateSchedules` in projects without
`protected-default-branch`.

`EditorService\CanModifySessions` differs: it lets such an identity in, unless the project has
`protected-default-branch`. The SQL editor serves people with custom roles only, on sessions of their own, and the
editor service is the only user of this check. That service tells the person's sessions from the others itself.

The other checks:

- `Scheduler\CanModifySchedules`, `OAuth\CanModifyAuthorization`, `Vault\CanModifyVariable` and
  `SandboxesService\CanManageAppRepoCredentials` refuse it, as they do any token without a role.
- `RunnerSyncApi\CanResolveConfigVariables` decides by the components its custom roles grant.
- `JobQueue\CanRunJob` and `RunnerSyncApi\CanRunAction` decide by the granted components too. With
  `protected-default-branch`, `CanRunAction` refuses it and `CanRunJob` also needs `canCreateJobs`.
- `Scheduler\CanViewSchedules`, `SandboxesService\CanManageApp`, `SandboxesService\CanAccessApps` and
  `EditorService\CanReadSessionCredentials` read no role.
- `CustomRole\RefuseCustomRoleToken` refuses it, see above.

## Development
Prerequisites:
* installed `docker` to run & develop the library

TL;DR:
```
docker compose run --rm dev-permission-checker composer install
docker compose run --rm dev-permission-checker composer ci
```

## Implementing new checker
Each action that needs to be validated has its own checker - a class implementing
`Keboola\PermissionChecker\Checker\PermissionCheckerInterface`. The interface has just a single method `checkPermission`
which receives `Keboola\PersmissionChecker\StorageApiToken` instance 
(different class that the token passed to `Keboola\PermissionChecker\PermissionChecker::checkPermissions()`!) 
and throws `Keboola\PermissionChecker\Exception\PermissionException` if the check fails.

If the checker requires any additional data or depends on some other service, it is free to require it through its constructor.

## License

MIT licensed, see [LICENSE](./LICENSE) file.

<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\SandboxesService;

use Keboola\PermissionChecker\Authz\AppAction;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;

/**
 * {@see CanManageAppRepoCredentials} for an app of the project of the token, which Connection can answer. The answer
 * replaces the whole rule, the project of the app included, so the caller has to compare the project itself.
 */
class CanManageAppRepoCredentialsByConnection extends CanManageAppRepoCredentials implements
    ServiceActionCheckInterface
{
    public function getAuthzChecks(): array
    {
        return [new AuthzCheck(AppAction::CREDENTIAL_MANAGE->value)];
    }
}

<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\SandboxesService;

use Keboola\PermissionChecker\Authz\AppAction;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;

class CanManageAppRepoCredentials implements ServiceActionCheckInterface
{
    /**
     * @param bool $askConnection lets Connection answer. The answer replaces the whole rule, the project of the app
     *     included, so the caller has to compare the project itself.
     */
    public function __construct(
        private readonly int $appId,
        private readonly string $appProjectId,
        private readonly bool $askConnection = false,
    ) {
    }

    public function getAuthzChecks(): array
    {
        return $this->askConnection ? [new AuthzCheck(AppAction::CREDENTIAL_MANAGE->value)] : [];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        if (!$token->isAdminToken()) {
            throw new PermissionDeniedException(sprintf(
                'Token is not authorized to manage credentials of app \'%s\', admin context is required',
                $this->appId,
            ));
        }

        if (!$token->isForProject($this->appProjectId)) {
            throw new PermissionDeniedException(sprintf(
                'Token is not authorized to manage credentials of app \'%s\', app is from different project',
                $this->appId,
            ));
        }

        if ($token->isOneOfRoles([Role::NONE, Role::READ_ONLY])) {
            throw PermissionDeniedException::roleDenied(
                $token->getRole(),
                sprintf('manage credentials of app \'%s\'', $this->appId),
            );
        }
    }
}

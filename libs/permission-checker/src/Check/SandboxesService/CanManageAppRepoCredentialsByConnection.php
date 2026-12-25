<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\SandboxesService;

use Keboola\PermissionChecker\Authz\AppAction;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ConditionalServiceActionCheckInterface;

/**
 * {@see CanManageAppRepoCredentials}, which Connection can answer. No right of a role says which project an app
 * belongs to, so an app of another project is refused also where the answer decides.
 */
class CanManageAppRepoCredentialsByConnection extends CanManageAppRepoCredentials implements
    ConditionalServiceActionCheckInterface
{
    public function __construct(
        private readonly int $appId,
        private readonly string $appProjectId,
    ) {
        parent::__construct($appId, $appProjectId);
    }

    public function getAuthzChecks(): array
    {
        return [new AuthzCheck(AppAction::CREDENTIAL_MANAGE->value)];
    }

    public function getRequiredChecks(): array
    {
        return [new CanManageApp($this->appId, $this->appProjectId)];
    }
}

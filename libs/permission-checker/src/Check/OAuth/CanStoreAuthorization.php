<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\OAuth;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\StorageApiToken;

/**
 * Storing credentials whose data the caller brings. No role decides it where the rule decides, so only the answer
 * of Connection narrows who may.
 */
class CanStoreAuthorization implements ServiceActionCheckInterface
{
    /**
     * @param int|string $branchId the branch of the credentials, as {@see AuthzCheck} takes it
     */
    public function __construct(
        private readonly string $componentId,
        private readonly int|string $branchId,
    ) {
    }

    public function getAuthzChecks(): array
    {
        return [new AuthzCheck('oauth:credential:create', $this->branchId, $this->componentId)];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
    }
}

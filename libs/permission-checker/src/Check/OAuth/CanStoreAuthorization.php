<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\OAuth;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;

/**
 * Storing credentials whose data the caller brings. Where the rule decides, every role but `readOnly` may, a token
 * without a role included.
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
        if ($token->getRole() === Role::READ_ONLY) {
            throw PermissionDeniedException::roleDenied($token->getRole(), 'store authorization');
        }
    }
}

<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\EditorService;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\StorageApiToken;

/**
 * The credentials of a session give write access to its workspace, so reading them takes the right to manage
 * sessions.
 */
class CanReadSessionCredentials implements ServiceActionCheckInterface
{
    /**
     * @param int|string $branchId the branch of the session, as {@see AuthzCheck} takes it
     */
    public function __construct(
        private readonly int|string $branchId,
    ) {
    }

    public function getAuthzChecks(): array
    {
        return [new AuthzCheck('editor:session:manage', $this->branchId)];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        // No rule of a role: every token the service lets to a session may read its credentials.
    }
}

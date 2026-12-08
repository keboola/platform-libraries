<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\CustomRole;

use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\PermissionCheckInterface;
use Keboola\PermissionChecker\StorageApiToken;

/**
 * Refuses the token of an identity that acts through custom roles only. A service that cannot yet
 * honour the narrower reach of such a token runs this check first; every other token passes.
 */
class RefuseCustomRoleToken implements PermissionCheckInterface
{
    public function checkPermissions(StorageApiToken $token): void
    {
        if ($token->isCustomRoleToken()) {
            throw PermissionDeniedException::customRoleTokenNotSupported();
        }
    }
}

<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\Notification;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\StorageApiToken;

/**
 * Subscriptions cover every component and carry their recipients, which no grant of a custom role narrows, so an
 * identity which acts through custom roles only, without a role, does not read them.
 */
class CanViewSubscriptions implements ServiceActionCheckInterface
{
    public function getAuthzChecks(): array
    {
        return [new AuthzCheck('notification:subscription:list')];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        if ($token->isCustomRoleTokenWithoutRole()) {
            throw PermissionDeniedException::customRoleTokenWithoutRole('read subscriptions');
        }
    }
}

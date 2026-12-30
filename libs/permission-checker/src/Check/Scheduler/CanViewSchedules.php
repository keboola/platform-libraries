<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\Scheduler;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\StorageApiToken;

class CanViewSchedules implements ServiceActionCheckInterface
{
    public function getAuthzChecks(): array
    {
        return [new AuthzCheck('scheduler:schedule:list')];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
    }
}

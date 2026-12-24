<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\Scheduler;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ScheduleOperation;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;

class CanModifySchedules implements ServiceActionCheckInterface
{
    /**
     * @param ?ScheduleOperation $operation lets Connection answer
     */
    public function __construct(
        private readonly ?BranchType $branchType,
        private readonly ?ScheduleOperation $operation = null,
    ) {
    }

    public function getAuthzChecks(): array
    {
        return $this->operation === null ? [] : [new AuthzCheck($this->operation->value)];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        $role = $token->getRole();
        if ($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH)) {
            $this->checkProtectedDefaultBranch($role);
        } else {
            $isAllowed = match ($role) {
                Role::ADMIN, Role::SHARE => true,
                default => false,
            };

            if (!$isAllowed) {
                throw new PermissionDeniedException(sprintf(
                    'Role "%s" is insufficient for this operation.',
                    $role->value,
                ));
            }
        }
    }

    private function checkProtectedDefaultBranch(Role $role): void
    {
        $isAllowed = match ($role) {
            Role::PRODUCTION_MANAGER => $this->branchType === null || $this->branchType === BranchType::DEFAULT,
            default => false,
        };

        if (!$isAllowed) {
            throw new PermissionDeniedException(sprintf(
                'Role "%s" is insufficient for this operation.',
                $role->value,
            ));
        }
    }
}

<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\Scheduler;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;

/**
 * Migrating a schedule reuses the source schedule's token instead of minting a new one, so unlike
 * {@see CanModifySchedules} it is also allowed for role-less tokens, which is what automated migrations run with.
 * An identity of custom roles only has no role either and is refused.
 */
class CanMigrateSchedules implements ServiceActionCheckInterface
{
    public function __construct(
        private readonly ?BranchType $branchType,
    ) {
    }

    public function getAuthzChecks(): array
    {
        return [new AuthzCheck('scheduler:schedule:migrate')];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        if ($token->isCustomRoleTokenWithoutRole()) {
            throw PermissionDeniedException::customRoleTokenWithoutRole('migrate schedules');
        }

        $role = $token->getRole();
        if ($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH)) {
            $this->checkProtectedDefaultBranch($role);
        } else {
            $isAllowed = match ($role) {
                Role::NONE, Role::ADMIN, Role::SHARE => true,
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

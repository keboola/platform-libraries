<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\Vault;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Authz\VariableOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;
use LogicException;

class CanModifyVariable implements ServiceActionCheckInterface
{
    /**
     * @param ?VariableOperation $operation with $branchId, lets Connection answer; give both or neither
     * @param int|string|null $branchId the branch of the variable, as {@see AuthzCheck} takes it; a variable of no
     *     branch counts as one of the default branch
     */
    public function __construct(
        private readonly ?BranchType $branchType,
        private readonly ?VariableOperation $operation = null,
        private readonly int|string|null $branchId = null,
    ) {
        if (($operation === null) !== ($branchId === null)) {
            throw new LogicException('Give both the operation and the branch of the variable, or neither.');
        }
    }

    public function getAuthzChecks(): array
    {
        if ($this->operation === null) {
            return [];
        }

        return [new AuthzCheck($this->operation->value, $this->branchId)];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        if ($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH)) {
            $this->checkProtectedDefaultBranch($token->getRole());
        } elseif ($token->isOneOfRoles([Role::NONE, Role::READ_ONLY])) {
            throw PermissionDeniedException::roleDenied($token->getRole(), 'modify variable');
        }
    }

    private function checkProtectedDefaultBranch(Role $role): void
    {
        $isAllowed = match ($role) {
            Role::PRODUCTION_MANAGER => $this->branchType === null || $this->branchType === BranchType::DEFAULT,
            Role::DEVELOPER, Role::REVIEWER => $this->branchType === BranchType::DEV,
            default => false,
        };

        if (!$isAllowed) {
            throw new PermissionDeniedException(sprintf(
                'Role "%s" is not allowed to modify variables %s branch',
                $role->value,
                $this->branchType ? 'on ' . $this->branchType->value : 'without',
            ));
        }
    }
}

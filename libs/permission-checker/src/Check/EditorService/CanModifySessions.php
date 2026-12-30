<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\EditorService;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;

class CanModifySessions implements ServiceActionCheckInterface
{
    /**
     * @param int|string|null $branchId the branch of the session, as {@see AuthzCheck} takes it; lets Connection
     *     answer
     */
    public function __construct(
        private readonly BranchType $branchType,
        private readonly int|string|null $branchId = null,
    ) {
    }

    public function getAuthzChecks(): array
    {
        if ($this->branchId === null) {
            return [];
        }

        return [new AuthzCheck('editor:session:manage', $this->branchId)];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        if ($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH)) {
            $this->checkProtectedDefaultBranch($token);
        } elseif ($token->isRole(Role::READ_ONLY)) {
            throw PermissionDeniedException::roleDenied($token->getRole(), 'modify sessions');
        }
    }

    private function checkProtectedDefaultBranch(StorageApiToken $token): void
    {
        $isAllowed = match ($token->getRole()) {
            Role::DEVELOPER, Role::REVIEWER => $this->branchType !== BranchType::DEFAULT,
            default => false,
        };

        if (!$isAllowed) {
            throw new PermissionDeniedException(sprintf(
                'Role "%s" is not allowed to modify sessions on %s branch',
                $token->getRole()->value,
                $this->branchType->value,
            ));
        }
    }
}

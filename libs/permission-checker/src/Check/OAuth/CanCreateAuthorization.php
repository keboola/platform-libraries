<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\OAuth;

use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\PermissionCheckInterface;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;

class CanCreateAuthorization implements PermissionCheckInterface
{
    public function __construct(
        private readonly ?BranchType $branchType,
    ) {
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        if ($token->isCustomRoleTokenWithoutRole()) {
            throw PermissionDeniedException::customRoleTokenWithoutRole('create authorization');
        }

        if ($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH)) {
            $isRoleAllowed = match ($token->getRole()) {
                Role::PRODUCTION_MANAGER => $this->branchType === null || $this->branchType === BranchType::DEFAULT,
                Role::DEVELOPER, Role::REVIEWER => $this->branchType === BranchType::DEV,
                default => false,
            };
        } else {
            $isRoleAllowed = match ($token->getRole()) {
                Role::READ_ONLY => false,
                default => true,
            };
        }

        if (!$isRoleAllowed) {
            throw PermissionDeniedException::roleDenied($token->getRole(), 'create authorization');
        }
    }
}

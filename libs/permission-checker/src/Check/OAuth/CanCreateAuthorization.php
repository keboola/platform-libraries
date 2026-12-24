<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\OAuth;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;
use LogicException;

class CanCreateAuthorization implements ServiceActionCheckInterface
{
    /**
     * @param ?string $componentId with $branchId, lets Connection answer; give both or neither
     * @param int|string|null $branchId the branch of the credentials, as {@see AuthzCheck} takes it; credentials
     *     of no branch count as ones of the default branch
     */
    public function __construct(
        private readonly ?BranchType $branchType,
        private readonly ?string $componentId = null,
        private readonly int|string|null $branchId = null,
    ) {
        if (($componentId === null) !== ($branchId === null)) {
            throw new LogicException('Give both the component and the branch of the credentials, or neither.');
        }
    }

    public function getAuthzChecks(): array
    {
        if ($this->componentId === null) {
            return [];
        }

        return [new AuthzCheck('oauth:credential:create', $this->branchId, $this->componentId)];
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

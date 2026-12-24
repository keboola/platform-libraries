<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\Notification;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Authz\SubscriptionOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;
use LogicException;

class CanModifySubscriptions implements ServiceActionCheckInterface
{
    /**
     * @param ?SubscriptionOperation $operation with $branchId, lets Connection answer; give both or neither
     * @param int|string|null $branchId the branch of the subscription, as {@see AuthzCheck} takes it
     */
    public function __construct(
        private readonly ?BranchType $branchType,
        private readonly ?SubscriptionOperation $operation = null,
        private readonly int|string|null $branchId = null,
    ) {
        if (($operation === null) !== ($branchId === null)) {
            throw new LogicException('Give both the operation and the branch of the subscription, or neither.');
        }
    }

    public function getAuthzChecks(): array
    {
        return $this->operation === null ? [] : [new AuthzCheck($this->operation->value, $this->branchId)];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        if ($token->isCustomRoleTokenWithoutRole()) {
            throw PermissionDeniedException::customRoleTokenWithoutRole('modify subscriptions');
        }

        if ($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH)) {
            $isRoleAllowed = match ($token->getRole()) {
                Role::PRODUCTION_MANAGER => $this->branchType === BranchType::DEFAULT,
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
            throw PermissionDeniedException::roleDenied($token->getRole(), 'modify subscriptions');
        }
    }
}

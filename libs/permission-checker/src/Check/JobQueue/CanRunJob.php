<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Check\JobQueue;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\ConditionalServiceActionCheckInterface;
use Keboola\PermissionChecker\Authz\JobOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;
use Keboola\PermissionChecker\TokenPermission;
use LogicException;

class CanRunJob implements ConditionalServiceActionCheckInterface
{
    /**
     * @param ?JobOperation $operation with $branchId, lets Connection answer; give both or neither
     * @param int|string|null $branchId the branch of the job, as {@see AuthzCheck} takes it. For
     *     {@see JobOperation::CANCEL} it has to be the branch stored in the job, never a value of the request: the
     *     job of a deleted branch is then still cancellable. A stored job may have no branch id: give
     *     {@see AuthzCheck::DEFAULT_BRANCH} then, as an operation without a branch is refused.
     */
    public function __construct(
        private readonly BranchType $branchType,
        private readonly string $componentId,
        private readonly ?JobOperation $operation = null,
        private readonly int|string|null $branchId = null,
    ) {
        if (($operation === null) !== ($branchId === null)) {
            throw new LogicException('Give both the operation and the branch of the job, or neither.');
        }
    }

    public function getAuthzChecks(): array
    {
        if ($this->operation === null) {
            return [];
        }

        // only a cancel takes its branch from a stored job, a job to run gets it from the caller
        $storedBranch = $this->operation === JobOperation::CANCEL && $this->branchId !== AuthzCheck::DEFAULT_BRANCH;

        return [new AuthzCheck($this->operation->value, $this->branchId, $this->componentId, $storedBranch)];
    }

    public function getRequiredChecks(): array
    {
        return [new HasQueueFeature()];
    }

    public function checkPermissions(StorageApiToken $token): void
    {
        foreach ($this->getRequiredChecks() as $required) {
            $required->checkPermissions($token);
        }

        if (!$token->hasAllowedComponent($this->componentId)) {
            throw PermissionDeniedException::missingComponent($this->componentId);
        }

        if ($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH)) {
            $this->checkProtectedDefaultBranch($token);
        } elseif ($token->isRole(Role::READ_ONLY)) {
            throw PermissionDeniedException::roleDenied($token->getRole(), 'run jobs');
        }
    }

    private function checkProtectedDefaultBranch(StorageApiToken $token): void
    {
        $isAllowed = match ($token->getRole()) {
            Role::PRODUCTION_MANAGER => $this->branchType === BranchType::DEFAULT,
            Role::DEVELOPER, Role::REVIEWER => $this->branchType !== BranchType::DEFAULT,
            Role::NONE => $token->hasPermission(TokenPermission::CAN_CREATE_JOBS),
            default => false,
        };

        if (!$isAllowed) {
            if ($token->getRole() === Role::NONE) {
                throw new PermissionDeniedException(sprintf(
                    'Role "%s" without "%s" permission is not allowed to run jobs on %s branch',
                    $token->getRole()->value,
                    TokenPermission::CAN_CREATE_JOBS->value,
                    $this->branchType->value,
                ));
            }

            throw new PermissionDeniedException(sprintf(
                'Role "%s" is not allowed to run jobs on %s branch',
                $token->getRole()->value,
                $this->branchType->value,
            ));
        }
    }
}

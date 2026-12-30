<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

/**
 * The answer of Connection to one {@see AuthzCheck}.
 */
final class AuthzDecision
{
    /**
     * @param ?string $deniedBy why Connection refused, for logs only
     * @param int|string|null $branchId the branch the answer names, null when it names none
     * @param ?string $componentId the component the answer names, null when it names none
     */
    public function __construct(
        public readonly string $action,
        public readonly bool $allowed,
        public readonly ?string $deniedBy = null,
        public readonly int|string|null $branchId = null,
        public readonly ?string $componentId = null,
    ) {
    }
}

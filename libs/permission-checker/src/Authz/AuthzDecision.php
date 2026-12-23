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
     */
    public function __construct(
        public readonly string $action,
        public readonly bool $allowed,
        public readonly ?string $deniedBy = null,
    ) {
    }
}

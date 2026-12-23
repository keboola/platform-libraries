<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

/**
 * One action on one object of the project of the token.
 */
final class AuthzCheck
{
    public const DEFAULT_BRANCH = 'default';

    /**
     * @param int|self::DEFAULT_BRANCH|null $branchId null for an action bound to the project
     * @param ?string $componentId only for an action bound to a component
     */
    public function __construct(
        public readonly string $action,
        public readonly int|string|null $branchId = null,
        public readonly ?string $componentId = null,
    ) {
    }

    /**
     * @return array{action: string, branchId?: int|string, componentId?: string}
     */
    public function toArray(): array
    {
        $data = ['action' => $this->action];
        if ($this->branchId !== null) {
            $data['branchId'] = $this->branchId;
        }
        if ($this->componentId !== null) {
            $data['componentId'] = $this->componentId;
        }

        return $data;
    }
}

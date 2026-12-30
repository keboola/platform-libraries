<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

use InvalidArgumentException;

/**
 * One action on one object of the project of the token.
 */
final class AuthzCheck
{
    public const DEFAULT_BRANCH = 'default';

    /** @var int|self::DEFAULT_BRANCH|null */
    public readonly int|string|null $branchId;

    /**
     * @param int|string|null $branchId a branch id, also as a string of digits, or {@see self::DEFAULT_BRANCH};
     *     null for an action bound to the project
     * @param ?string $componentId only for an action bound to a component
     * @param bool $storedBranch the branch id comes from the record of the service, so an id Connection no longer
     *     knows counts as a development branch; never set it for a branch id which comes from a request
     */
    public function __construct(
        public readonly string $action,
        int|string|null $branchId = null,
        public readonly ?string $componentId = null,
        public readonly bool $storedBranch = false,
    ) {
        if (is_string($branchId) && $branchId !== self::DEFAULT_BRANCH) {
            if (!ctype_digit($branchId)) {
                throw new InvalidArgumentException('A branch is given by its id or as the default branch.');
            }
            $branchId = (int) $branchId;
        }

        $this->branchId = $branchId;
    }

    /**
     * @return array{action: string, branchId?: int|string, componentId?: string, storedBranch?: true}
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
        if ($this->storedBranch) {
            $data['storedBranch'] = true;
        }

        return $data;
    }
}

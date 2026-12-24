<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker;

use Keboola\PermissionChecker\Authz\AuthzStage;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;

class StorageApiToken
{
    public function __construct(
        private readonly array $features = [],
        private readonly ?string $role = null,
        private readonly ?array $allowedComponents = null,
        private readonly array $permissions = [],
        private readonly ?string $projectId = null,
        private readonly bool $isAdminToken = false,
        private readonly bool $isCustomRoleToken = false,
    ) {
    }

    public static function fromTokenInterface(BaseStorageApiToken $token): self
    {
        return new self(
            $token->getFeatures(),
            $token->getRole(),
            $token->getAllowedComponents(),
            $token->getPermissions(),
            $token->getProjectId(),
            $token->isAdminToken(),
            $token->isCustomRoleToken(),
        );
    }

    public function hasFeature(Feature $feature): bool
    {
        return in_array($feature->value, $this->features, true);
    }

    public function getAuthzStage(): AuthzStage
    {
        return AuthzStage::fromProjectFeatures($this->features);
    }

    public function getRole(): Role
    {
        return $this->role ? Role::from($this->role) : Role::NONE;
    }

    public function isRole(Role $role): bool
    {
        return $this->getRole() === $role;
    }

    /**
     * @param Role[] $roles
     */
    public function isOneOfRoles(array $roles): bool
    {
        return in_array($this->getRole(), $roles, true);
    }

    public function hasAllowedComponent(string $componentId): bool
    {
        // Connection leaves `componentAccess` out of a token detail without component grants. For a
        // custom-role token that means no component; for other tokens it means no restriction.
        if ($this->allowedComponents === null) {
            return !$this->isCustomRoleToken;
        }

        return in_array($componentId, $this->allowedComponents, true);
    }

    /**
     * @return TokenPermission[]
     */
    public function getPermissions(): array
    {
        return array_filter(
            array_map(
                function (string $value) {
                    return TokenPermission::tryFrom($value);
                },
                $this->permissions,
            ),
            function (?TokenPermission $permission) {
                return $permission !== null;
            },
        );
    }

    public function hasPermission(TokenPermission $permission): bool
    {
        return in_array($permission, $this->getPermissions());
    }

    public function isForProject(string $projectId): bool
    {
        return $this->projectId === $projectId;
    }

    public function isAdminToken(): bool
    {
        return $this->isAdminToken;
    }

    public function isCustomRoleToken(): bool
    {
        return $this->isCustomRoleToken;
    }

    /**
     * An identity whose rights come from custom roles only, a person or a data app: no role says what it may do.
     */
    public function isCustomRoleTokenWithoutRole(): bool
    {
        return $this->isCustomRoleToken && $this->getRole() === Role::NONE;
    }
}

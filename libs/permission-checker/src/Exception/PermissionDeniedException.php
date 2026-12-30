<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Exception;

use Keboola\CommonExceptions\UserExceptionInterface;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use RuntimeException;
use Throwable;

class PermissionDeniedException extends RuntimeException implements UserExceptionInterface
{
    public const REASON_CUSTOM_ROLE_TOKEN_NOT_SUPPORTED = 'customRoleTokenNotSupported';
    public const REASON_CUSTOM_ROLE_TOKEN_WITHOUT_ROLE = 'customRoleTokenWithoutRole';
    public const REASON_DENIED_BY_AUTHORIZATION = 'deniedByAuthorization';

    public function __construct(
        string $message = '',
        int $code = 403,
        ?Throwable $previous = null,
        private readonly ?string $reason = null,
    ) {
        parent::__construct($message, $code, $previous);
    }

    /**
     * Machine-readable name of the refusal, for services that answer with a named error; null when the
     * refusal has none.
     */
    public function getReason(): ?string
    {
        return $this->reason;
    }

    public static function customRoleTokenNotSupported(): self
    {
        return new self(
            'This service does not support an identity that acts through custom roles only.',
            reason: self::REASON_CUSTOM_ROLE_TOKEN_NOT_SUPPORTED,
        );
    }

    /**
     * No role of the identity allows the action, and its custom roles have no grant which would.
     */
    public static function customRoleTokenWithoutRole(string $action): self
    {
        return new self(
            sprintf('An identity that acts through custom roles only is not allowed to %s', $action),
            reason: self::REASON_CUSTOM_ROLE_TOKEN_WITHOUT_ROLE,
        );
    }

    /**
     * Connection refused the action.
     */
    public static function deniedByAuthorization(string $action): self
    {
        return new self(
            sprintf('You are not allowed to perform the action "%s"', $action),
            reason: self::REASON_DENIED_BY_AUTHORIZATION,
        );
    }

    public static function missingFeature(Feature $feature): self
    {
        return new self(sprintf('Project does not have feature "%s" enabled', $feature->value));
    }

    public static function missingComponent(string $componentId): self
    {
        return new self(sprintf('Token is not allowed to run component "%s"', $componentId));
    }

    public static function roleDenied(Role $role, string $action): self
    {
        return new self(sprintf('Role "%s" is not allowed to %s', $role->value, $action));
    }
}

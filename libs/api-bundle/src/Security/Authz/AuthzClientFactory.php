<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\Authz;

use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use LogicException;

/**
 * The client of a service whose `authz_check_enabled` switch may come from the environment, which is known only
 * at runtime. Without a client the PermissionChecker decides by its rules.
 */
final class AuthzClientFactory
{
    public static function create(mixed $enabled, AuthzClientInterface $client): ?AuthzClientInterface
    {
        return self::isEnabled($enabled) ? $client : null;
    }

    /**
     * @throws LogicException for a value which is not a boolean, so that a typo does not leave the check off
     */
    public static function isEnabled(mixed $value): bool
    {
        // null: an unset variable with an empty default
        $enabled = $value === null ? false : filter_var($value, FILTER_VALIDATE_BOOL, FILTER_NULL_ON_FAILURE);
        if ($enabled === null) {
            throw new LogicException(
                'keboola_api.authz_check_enabled must be a boolean: true, false, 1, 0, on, off, yes or no.',
            );
        }

        return $enabled;
    }
}

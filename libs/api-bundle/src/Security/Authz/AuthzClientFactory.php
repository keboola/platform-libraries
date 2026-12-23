<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\Authz;

use Keboola\PermissionChecker\Authz\AuthzClientInterface;

/**
 * The client of a service whose `authz_check_enabled` switch may come from the environment, which is known only
 * at runtime. Without a client the PermissionChecker decides by its rules.
 */
final class AuthzClientFactory
{
    public static function create(bool $enabled, AuthzClientInterface $client): ?AuthzClientInterface
    {
        return $enabled ? $client : null;
    }
}

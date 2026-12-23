<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\Authz;

use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\PermissionChecker;
use Psr\Log\LoggerInterface;

/**
 * Builds the checker of a service whose `authz_check_enabled` switch may come from the environment, which is
 * known only at runtime.
 */
final class PermissionCheckerFactory
{
    public static function create(
        bool $enabled,
        AuthzClientInterface $client,
        LoggerInterface $logger,
    ): PermissionChecker {
        return new PermissionChecker($enabled ? $client : null, $logger);
    }
}

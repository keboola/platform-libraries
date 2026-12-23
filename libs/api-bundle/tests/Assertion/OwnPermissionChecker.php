<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Keboola\PermissionChecker\PermissionChecker;

/**
 * A checker an application registers in its own way.
 */
class OwnPermissionChecker extends PermissionChecker
{
    public static function create(): PermissionChecker
    {
        return new PermissionChecker();
    }
}

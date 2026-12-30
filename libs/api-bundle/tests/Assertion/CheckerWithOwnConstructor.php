<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Keboola\PermissionChecker\PermissionChecker;

/**
 * A checker whose constructor takes no client.
 */
class CheckerWithOwnConstructor extends PermissionChecker
{
    public function __construct()
    {
        parent::__construct();
    }
}

<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Check\EditorService;

use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Check\EditorService\CanReadSessionCredentials;
use PHPUnit\Framework\TestCase;

class CanReadSessionCredentialsTest extends TestCase
{
    public function testAsksToManageSessionsOfTheBranch(): void
    {
        $checks = (new CanReadSessionCredentials('456'))->getAuthzChecks();

        self::assertSame(
            [['action' => 'editor:session:manage', 'branchId' => 456]],
            array_map(static fn(AuthzCheck $check) => $check->toArray(), $checks),
        );
    }
}

<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Check\SandboxesService;

use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Check\SandboxesService\CanManageAppRepoCredentials;
use Keboola\PermissionChecker\Check\SandboxesService\CanManageAppRepoCredentialsByConnection;
use PHPUnit\Framework\TestCase;

class CanManageAppRepoCredentialsByConnectionTest extends TestCase
{
    public function testOnlyThisCheckAsksConnection(): void
    {
        self::assertNotInstanceOf(ServiceActionCheckInterface::class, new CanManageAppRepoCredentials(1, '123'));

        $checks = (new CanManageAppRepoCredentialsByConnection(1, '123'))->getAuthzChecks();
        self::assertCount(1, $checks);
        self::assertSame(['action' => 'sandboxes:app:credential:manage'], $checks[0]->toArray());
    }
}

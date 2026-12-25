<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Check\SandboxesService;

use Generator;
use Keboola\PermissionChecker\Authz\AppAction;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Check\SandboxesService\CanAccessApps;
use Keboola\PermissionChecker\StorageApiToken;
use PHPUnit\Framework\TestCase;

class CanAccessAppsTest extends TestCase
{
    public function testAsksEveryGivenActionWithoutABranch(): void
    {
        $checks = (new CanAccessApps(AppAction::UPDATE, AppAction::DEPLOY))->getAuthzChecks();

        self::assertSame(
            [['action' => 'sandboxes:app:update'], ['action' => 'sandboxes:app:deploy']],
            array_map(static fn(AuthzCheck $check) => $check->toArray(), $checks),
        );
    }

    /** @dataProvider provideRoles */
    public function testNoRuleOfARole(?string $role): void
    {
        $this->expectNotToPerformAssertions();

        (new CanAccessApps(AppAction::DELETE))->checkPermissions(new StorageApiToken(role: $role, projectId: '1'));
    }

    public static function provideRoles(): Generator
    {
        yield 'no role' => [null];
        yield 'readOnly' => ['readOnly'];
        yield 'admin' => ['admin'];
    }
}

<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Check\CustomRole;

use Generator;
use Keboola\PermissionChecker\Check\CustomRole\RefuseCustomRoleToken;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;
use PHPUnit\Framework\TestCase;

class RefuseCustomRoleTokenTest extends TestCase
{
    public static function provideAllowedTokens(): Generator
    {
        yield 'master token' => [new StorageApiToken(role: Role::ADMIN->value, isAdminToken: true)];
        yield 'limited token' => [new StorageApiToken(permissions: ['canManageBuckets'])];
    }

    /**
     * @dataProvider provideAllowedTokens
     */
    public function testOrdinaryTokenPasses(StorageApiToken $token): void
    {
        (new RefuseCustomRoleToken())->checkPermissions($token);

        $this->expectNotToPerformAssertions();
    }

    public function testCustomRoleTokenIsRefused(): void
    {
        $token = new StorageApiToken(permissions: ['canManageBuckets'], isCustomRoleToken: true);

        try {
            (new RefuseCustomRoleToken())->checkPermissions($token);
            self::fail('The token of a custom role must be refused.');
        } catch (PermissionDeniedException $e) {
            self::assertSame(403, $e->getCode());
            self::assertSame('customRoleTokenNotSupported', $e->getReason());
            self::assertSame(
                'This service does not support an identity that acts through custom roles only.',
                $e->getMessage(),
            );
        }
    }
}

<?php

declare(strict_types=1);

namespace Keboola\PersmissionChecker\Tests;

use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use Keboola\PermissionChecker\StorageApiToken;
use Keboola\PermissionChecker\TokenPermission;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use PHPUnit\Framework\TestCase;
use ValueError;

class StorageApiTokenTest extends TestCase
{
    public function testHasFeature(): void
    {
        $token = new StorageApiToken(
            features: ['queuev2', 'invalid-feature'],
        );
        self::assertTrue($token->hasFeature(Feature::QUEUE_V2));
        self::assertFalse($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH));
    }

    public function testGetRole(): void
    {
        // no role
        $token = new StorageApiToken(
            role: null,
        );
        self::assertSame(Role::NONE, $token->getRole());
        self::assertTrue($token->isRole(Role::NONE));
        self::assertTrue($token->isOneOfRoles([Role::NONE, Role::READ_ONLY]));
        self::assertFalse($token->isOneOfRoles([Role::READ_ONLY]));

        // valid role
        $token = new StorageApiToken(
            role: 'readOnly',
        );
        self::assertSame(Role::READ_ONLY, $token->getRole());
        self::assertTrue($token->isRole(Role::READ_ONLY));
        self::assertTrue($token->isOneOfRoles([Role::NONE, Role::READ_ONLY]));
        self::assertFalse($token->isOneOfRoles([Role::SHARE]));

        // invalid role
        $token = new StorageApiToken(
            role: 'invalid-role',
        );
        $this->expectException(ValueError::class);
        $this->expectExceptionMessage('"invalid-role" is not a valid backing value');
        $token->getRole();
    }

    public function testHasAllowedComponent(): void
    {
        // no allowed components list
        $token = new StorageApiToken(
            allowedComponents: null,
        );
        self::assertTrue($token->hasAllowedComponent('component-1'));

        // no list in the detail of a custom-role token: its roles grant no component
        $token = new StorageApiToken(
            allowedComponents: null,
            isCustomRoleToken: true,
        );
        self::assertFalse($token->hasAllowedComponent('component-1'));

        // a custom-role token with grants
        $token = new StorageApiToken(
            allowedComponents: ['component-1'],
            isCustomRoleToken: true,
        );
        self::assertTrue($token->hasAllowedComponent('component-1'));
        self::assertFalse($token->hasAllowedComponent('component-2'));

        // empty allowed components list
        $token = new StorageApiToken(
            allowedComponents: [],
        );
        self::assertFalse($token->hasAllowedComponent('component-1'));

        // explicit allowed components list
        $token = new StorageApiToken(
            allowedComponents: ['component-1', 'component-2'],
        );
        self::assertTrue($token->hasAllowedComponent('component-1'));
        self::assertFalse($token->hasAllowedComponent('component-3'));
    }

    public function testFromTokenInterface(): void
    {
        $token = StorageApiToken::fromTokenInterface(new class extends BaseStorageApiToken {
            public function __construct()
            {
                parent::__construct([], '', AuthType::STORAGE_TOKEN);
            }

            public function getFeatures(): array
            {
                return ['queuev2', 'invalid-feature'];
            }

            public function getRole(): ?string
            {
                return 'readOnly';
            }

            public function getAllowedComponents(): ?array
            {
                return ['component-1', 'component-2'];
            }

            public function getPermissions(): array
            {
                return ['canCreateJobs', 'canManageBuckets'];
            }

            public function getProjectId(): string
            {
                return '123';
            }

            public function isAdminToken(): bool
            {
                return true;
            }
        });

        self::assertTrue($token->hasFeature(Feature::QUEUE_V2));
        self::assertFalse($token->hasFeature(Feature::PROTECTED_DEFAULT_BRANCH));
        self::assertTrue($token->isRole(Role::READ_ONLY));
        self::assertTrue($token->hasAllowedComponent('component-1'));
        self::assertFalse($token->hasAllowedComponent('component-3'));
        self::assertTrue($token->hasPermission(TokenPermission::CAN_CREATE_JOBS));
        self::assertFalse($token->hasPermission(TokenPermission::CAN_MANAGE_TOKENS));
        self::assertSame([TokenPermission::CAN_CREATE_JOBS], $token->getPermissions());
        self::assertTrue($token->isForProject('123'));
        self::assertFalse($token->isForProject('456'));
        self::assertTrue($token->isAdminToken());
    }

    public function testIsForProject(): void
    {
        $token = new StorageApiToken(
            projectId: '123',
        );
        self::assertTrue($token->isForProject('123'));
        self::assertFalse($token->isForProject('456'));
    }

    /**
     * @return iterable<string, array{array<string, mixed>, bool, bool, Role}>
     */
    public static function provideTokenPayloads(): iterable
    {
        $owner = ['id' => '456', 'name' => 'project', 'features' => []];

        yield 'master token' => [
            [
                'id' => '1',
                'isCustomRoleToken' => false,
                'owner' => $owner,
                'admin' => ['id' => '246', 'role' => 'admin'],
            ],
            false,
            true,
            Role::ADMIN,
        ];
        yield 'limited token' => [
            ['id' => '2', 'isCustomRoleToken' => false, 'canManageBuckets' => true, 'owner' => $owner],
            false,
            false,
            Role::NONE,
        ];
        yield 'token of a custom role' => [
            ['id' => '3', 'isCustomRoleToken' => true, 'canManageBuckets' => true, 'owner' => $owner],
            true,
            false,
            Role::NONE,
        ];
        yield 'payload without the isCustomRoleToken key' => [
            ['id' => '4', 'canManageBuckets' => true, 'owner' => $owner],
            false,
            false,
            Role::NONE,
        ];
        yield 'non-bool string isCustomRoleToken' => [
            ['id' => '5', 'isCustomRoleToken' => 'true', 'canManageBuckets' => true, 'owner' => $owner],
            false,
            false,
            Role::NONE,
        ];
        yield 'non-bool int isCustomRoleToken' => [
            ['id' => '6', 'isCustomRoleToken' => 1, 'canManageBuckets' => true, 'owner' => $owner],
            false,
            false,
            Role::NONE,
        ];
    }

    /**
     * @dataProvider provideTokenPayloads
     * @param array<string, mixed> $payload
     */
    public function testFromTokenInterfaceWithPayload(
        array $payload,
        bool $isCustomRoleToken,
        bool $isAdminToken,
        Role $role,
    ): void {
        $token = StorageApiToken::fromTokenInterface(
            new BaseStorageApiToken($payload, 'value', AuthType::STORAGE_TOKEN),
        );

        self::assertSame($isCustomRoleToken, $token->isCustomRoleToken());
        self::assertSame($isAdminToken, $token->isAdminToken());
        self::assertSame($role, $token->getRole());
    }

    public function testIsCustomRoleTokenDefaultsToFalse(): void
    {
        self::assertFalse((new StorageApiToken())->isCustomRoleToken());
        self::assertTrue((new StorageApiToken(isCustomRoleToken: true))->isCustomRoleToken());
    }

    public function testIsAdminToken(): void
    {
        $adminToken = new StorageApiToken(isAdminToken: true);
        self::assertTrue($adminToken->isAdminToken());

        $nonAdminToken = new StorageApiToken(isAdminToken: false);
        self::assertFalse($nonAdminToken->isAdminToken());

        $defaultToken = new StorageApiToken();
        self::assertFalse($defaultToken->isAdminToken());
    }
}

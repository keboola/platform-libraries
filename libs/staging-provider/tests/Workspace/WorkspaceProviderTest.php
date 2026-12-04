<?php

declare(strict_types=1);

namespace Keboola\StagingProvider\Tests\Workspace;

use Generator;
use Keboola\CommonExceptions\UserExceptionInterface;
use Keboola\KeyGenerator\PemKeyCertificatePair;
use Keboola\StagingProvider\Exception\ReadOnlyStorageAccessRefusedException;
use Keboola\StagingProvider\Exception\StagingNotSupportedByProjectException;
use Keboola\StagingProvider\Exception\StagingProviderException;
use Keboola\StagingProvider\Staging\StagingType;
use Keboola\StagingProvider\Workspace\Configuration\NetworkPolicy;
use Keboola\StagingProvider\Workspace\Configuration\NewWorkspaceConfig;
use Keboola\StagingProvider\Workspace\SnowflakeKeypairGenerator;
use Keboola\StagingProvider\Workspace\Workspace;
use Keboola\StagingProvider\Workspace\WorkspaceInterface;
use Keboola\StagingProvider\Workspace\WorkspaceProvider;
use Keboola\StagingProvider\Workspace\WorkspaceWithCredentials;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApi\Components;
use Keboola\StorageApi\WorkspaceLoginType;
use Keboola\StorageApi\Workspaces;
use Keboola\StorageApi\Workspaces\ResetCredentialsRequest;
use Keboola\StorageApiBranch\StorageApiToken;
use PHPUnit\Framework\TestCase;

class WorkspaceProviderTest extends TestCase
{
    /**
     * Without an explicit login type a Snowflake workspace gets a service key-pair login: Connection refuses
     * to create Snowflake workspaces that would fall back to password authentication.
     */
    public function testCreateNewWorkspace(): void
    {
        $workspaceId = '123456';
        $backendSize = 'large';
        $publicKey = 'public-key';
        $privateKey = 'private-key';

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient
            ->expects(self::once())
            ->method('createConfigurationWorkspace')
            ->with(
                'test-component',
                'test-config',
                [
                    'backend' => 'snowflake',
                    'networkPolicy' => 'user',
                    'backendSize' => $backendSize,
                    'loginType' => WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR,
                    'publicKey' => $publicKey,
                ],
                true,
            )
            ->willReturn([
                'id' => $workspaceId,
                'backendSize' => $backendSize,
                'connection' => [
                    'backend' => 'snowflake',
                    'host' => 'some-host',
                    'warehouse' => 'some-warehouse',
                    'database' => 'some-database',
                    'schema' => 'some-schema',
                    'user' => 'some-user',
                    'loginType' => WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR->value,
                ],
            ]);

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator
            ->expects(self::once())
            ->method('generateKeyPair')
            ->willReturn(new PemKeyCertificatePair(
                privateKey: $privateKey,
                publicKey: $publicKey,
            ));

        $storageApiToken = $this->createMock(StorageApiToken::class);
        $storageApiToken
            ->expects(self::once())
            ->method('getTokenInfo')
            ->willReturn([
                'owner' => [
                    'hasSnowflake' => true,
                ],
            ]);

        $config = new NewWorkspaceConfig(
            StagingType::WorkspaceSnowflake,
            'test-component',
            'test-config',
            $backendSize,
            null,
            NetworkPolicy::USER,
            null,
        );

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $workspace = $workspaceProvider->createNewWorkspace($storageApiToken, $config);

        self::assertSame($workspaceId, $workspace->getWorkspaceId());
        self::assertSame($backendSize, $workspace->getBackendSize());
        self::assertSame('snowflake', $workspace->getBackendType());
        self::assertSame(WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR, $workspace->getLoginType());
        self::assertSame(
            [
                'host' => 'some-host',
                'warehouse' => 'some-warehouse',
                'database' => 'some-database',
                'schema' => 'some-schema',
                'user' => 'some-user',
                'password' => null,
                'privateKey' => $privateKey,
                'account' => 'some-host',
            ],
            $workspace->getCredentials(),
        );
    }

    public function testCreateNewWorkspaceWithoutConfigId(): void
    {
        $workspaceId = '123456';
        $backendSize = 'large';
        $publicKey = 'public-key';
        $privateKey = 'private-key';

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient
            ->expects(self::never())
            ->method('createConfigurationWorkspace');

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient
            ->expects(self::once())
            ->method('createWorkspace')
            ->with(
                [
                    'backend' => 'snowflake',
                    'networkPolicy' => 'system',
                    'backendSize' => $backendSize,
                    'readOnlyStorageAccess' => true,
                    'loginType' => WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR,
                    'publicKey' => $publicKey,
                ],
                true,
            )
            ->willReturn([
                'id' => $workspaceId,
                'backendSize' => $backendSize,
                'connection' => [
                    'backend' => 'snowflake',
                    'host' => 'some-host',
                    'warehouse' => 'some-warehouse',
                    'database' => 'some-database',
                    'schema' => 'some-schema',
                    'user' => 'some-user',
                    'loginType' => WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR->value,
                ],
            ]);

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator
            ->expects(self::once())
            ->method('generateKeyPair')
            ->willReturn(new PemKeyCertificatePair(
                privateKey: $privateKey,
                publicKey: $publicKey,
            ));

        $storageApiToken = $this->createMock(StorageApiToken::class);
        $storageApiToken
            ->expects(self::once())
            ->method('getTokenInfo')
            ->willReturn([
                'owner' => [
                    'hasSnowflake' => true,
                ],
            ]);

        $config = new NewWorkspaceConfig(
            StagingType::WorkspaceSnowflake,
            'test-component',
            null,
            $backendSize,
            true,
            NetworkPolicy::SYSTEM,
            null,
        );

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $workspace = $workspaceProvider->createNewWorkspace($storageApiToken, $config);

        self::assertSame($workspaceId, $workspace->getWorkspaceId());
        self::assertSame($backendSize, $workspace->getBackendSize());
        self::assertSame('snowflake', $workspace->getBackendType());
        self::assertSame(WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR, $workspace->getLoginType());
        self::assertSame(
            [
                'host' => 'some-host',
                'warehouse' => 'some-warehouse',
                'database' => 'some-database',
                'schema' => 'some-schema',
                'user' => 'some-user',
                'password' => null,
                'privateKey' => $privateKey,
                'account' => 'some-host',
            ],
            $workspace->getCredentials(),
        );
    }

    /**
     * The Snowflake-only default must not leak into other backends: a BigQuery workspace without an explicit
     * login type is still created without "loginType" and without any key pair.
     */
    public function testCreateNewBigQueryWorkspaceWithoutLoginType(): void
    {
        $workspaceId = '123456';

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient
            ->expects(self::once())
            ->method('createWorkspace')
            ->with(
                [
                    'backend' => 'bigquery',
                    'networkPolicy' => 'system',
                ],
                true,
            )
            ->willReturn([
                'id' => $workspaceId,
                'backendSize' => 'small',
                'connection' => [
                    'backend' => 'bigquery',
                    'schema' => 'some-schema',
                    'region' => 'us',
                    'credentials' => ['type' => 'service_account'],
                ],
            ]);

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $storageApiToken = $this->createMock(StorageApiToken::class);
        $storageApiToken
            ->expects(self::once())
            ->method('getTokenInfo')
            ->willReturn([
                'owner' => [
                    'hasBigquery' => true,
                ],
            ]);

        $config = new NewWorkspaceConfig(
            StagingType::WorkspaceBigquery,
            'test-component',
            null,
            null,
            null,
            NetworkPolicy::SYSTEM,
            null,
        );

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $workspace = $workspaceProvider->createNewWorkspace($storageApiToken, $config);

        self::assertSame($workspaceId, $workspace->getWorkspaceId());
        self::assertSame('bigquery', $workspace->getBackendType());
        self::assertSame(WorkspaceLoginType::DEFAULT, $workspace->getLoginType());
    }

    public function testCreateNewWorkspaceWithKeyPairLogin(): void
    {
        $workspaceId = '123456';
        $backendSize = 'large';
        $publicKey = 'public-key';
        $privateKey = 'private-key';

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient
            ->expects(self::once())
            ->method('createConfigurationWorkspace')
            ->with(
                'test-component',
                'test-config',
                [
                    'backend' => 'snowflake',
                    'backendSize' => $backendSize,
                    'networkPolicy' => 'system',
                    'loginType' => WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR,
                    'publicKey' => $publicKey,
                ],
                true,
            )
            ->willReturn([
                'id' => $workspaceId,
                'backendSize' => $backendSize,
                'connection' => [
                    'backend' => 'snowflake',
                    'host' => 'some-host',
                    'warehouse' => 'some-warehouse',
                    'database' => 'some-database',
                    'schema' => 'some-schema',
                    'user' => 'some-user',
                ],
            ]);

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator
            ->expects(self::once())
            ->method('generateKeyPair')
            ->willReturn(new PemKeyCertificatePair(
                privateKey: $privateKey,
                publicKey: $publicKey,
            ));

        $storageApiToken = $this->createMock(StorageApiToken::class);
        $storageApiToken
            ->expects(self::once())
            ->method('getTokenInfo')
            ->willReturn([
                'owner' => [
                    'hasSnowflake' => true,
                ],
            ]);

        $config = new NewWorkspaceConfig(
            StagingType::WorkspaceSnowflake,
            'test-component',
            'test-config',
            $backendSize,
            null,
            NetworkPolicy::SYSTEM,
            WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR,
        );

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $workspace = $workspaceProvider->createNewWorkspace($storageApiToken, $config);

        self::assertSame($workspaceId, $workspace->getWorkspaceId());
        self::assertSame($backendSize, $workspace->getBackendSize());
        self::assertSame('snowflake', $workspace->getBackendType());
        self::assertSame(
            [
                'host' => 'some-host',
                'warehouse' => 'some-warehouse',
                'database' => 'some-database',
                'schema' => 'some-schema',
                'user' => 'some-user',
                'password' => null,
                'privateKey' => $privateKey,
                'account' => 'some-host',
            ],
            $workspace->getCredentials(),
        );
    }

    public function testCreateNewWorkspaceForNonWorkspaceStagingThrowsError(): void
    {
        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $this->expectException(StagingProviderException::class);
        $this->expectExceptionMessage('Can\'t create workspace for staging type "local"');

        $workspaceProvider->createNewWorkspace(
            $this->createMock(StorageApiToken::class),
            new NewWorkspaceConfig(
                stagingType: StagingType::Local,
                componentId: 'test-component',
                configId: null,
                size: null,
                useReadonlyRole: null,
                networkPolicy: NetworkPolicy::SYSTEM,
                loginType: null,
            ),
        );
    }

    public function testCreateNewWorkspaceWithUnsupportedBackend(): void
    {
        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $storageApiToken = $this->createMock(StorageApiToken::class);
        $storageApiToken
            ->expects(self::once())
            ->method('getTokenInfo')
            ->willReturn([
                'owner' => [
                    // no hasSnowflake/hasBigquery
                ],
            ]);

        $config = new NewWorkspaceConfig(
            StagingType::WorkspaceSnowflake,
            'test-component',
            'test-config',
            'large',
            null,
            NetworkPolicy::SYSTEM,
            null,
        );

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $this->expectException(StagingNotSupportedByProjectException::class);
        $this->expectExceptionMessage('The project does not support "workspace-snowflake" staging.');

        $workspaceProvider->createNewWorkspace($storageApiToken, $config);
    }

    public static function provideReadOnlyStorageRefusal(): Generator
    {
        yield 'configuration workspace' => ['test-config'];
        yield 'workspace without configuration' => [null];
    }

    /**
     * @dataProvider provideReadOnlyStorageRefusal
     */
    public function testCreateNewWorkspaceRefusedReadOnlyStorageIsUserError(?string $configId): void
    {
        $refusal = self::createReachRefusal('workspace.readOnlyStorage');

        $componentsApiClient = $this->createMock(Components::class);
        $workspacesApiClient = $this->createMock(Workspaces::class);
        if ($configId !== null) {
            $componentsApiClient
                ->expects(self::once())
                ->method('createConfigurationWorkspace')
                ->willThrowException($refusal);
            $workspacesApiClient->expects(self::never())->method(self::anything());
        } else {
            $workspacesApiClient->expects(self::once())->method('createWorkspace')->willThrowException($refusal);
            $componentsApiClient->expects(self::never())->method(self::anything());
        }

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $this->createMock(SnowflakeKeypairGenerator::class),
        );

        try {
            $workspaceProvider->createNewWorkspace(
                $this->createBigQueryToken(),
                self::createReadOnlyBigQueryConfig($configId),
            );
            self::fail('Expected exception was not thrown.');
        } catch (ReadOnlyStorageAccessRefusedException $e) {
            self::assertInstanceOf(UserExceptionInterface::class, $e);
            self::assertSame(
                'Limited tokens cannot use read-only storage access. Set "read_only_storage_access" to false to '
                . 'use copy input mapping, or use a token with "canManageBuckets".',
                $e->getMessage(),
            );
            self::assertSame($refusal, $e->getPrevious());
        }
    }

    public static function provideOtherCreateErrors(): Generator
    {
        yield 'reach refusal of another rule' => [self::createReachRefusal('workspace.login')];
        yield '403 without a code' => [new ClientException('Forbidden', 403)];
        yield 'same code with another status' => [
            new ClientException('Bad request', 400, null, 'storage.tokens.customRoleReachRefused', [
                'params' => ['rule' => 'workspace.readOnlyStorage'],
            ]),
        ];
        yield 'server error' => [new ClientException('Application error.', 500)];
    }

    /**
     * @dataProvider provideOtherCreateErrors
     */
    public function testCreateNewWorkspaceKeepsOtherErrors(ClientException $error): void
    {
        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::once())->method('createWorkspace')->willThrowException($error);

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $this->createMock(Components::class),
            $this->createMock(SnowflakeKeypairGenerator::class),
        );

        try {
            $workspaceProvider->createNewWorkspace(
                $this->createBigQueryToken(),
                self::createReadOnlyBigQueryConfig(null),
            );
            self::fail('Expected exception was not thrown.');
        } catch (ClientException $e) {
            self::assertSame($error, $e);
        }
    }

    private static function createReachRefusal(string $rule): ClientException
    {
        return new ClientException(
            sprintf('The reach rule "%s" refuses this operation to a limited token.', $rule),
            403,
            null,
            'storage.tokens.customRoleReachRefused',
            [
                'error' => sprintf('The reach rule "%s" refuses this operation to a limited token.', $rule),
                'code' => 'storage.tokens.customRoleReachRefused',
                'params' => ['rule' => $rule],
            ],
        );
    }

    private function createBigQueryToken(): StorageApiToken
    {
        $storageApiToken = $this->createMock(StorageApiToken::class);
        $storageApiToken
            ->expects(self::once())
            ->method('getTokenInfo')
            ->willReturn(['owner' => ['hasBigquery' => true]]);

        return $storageApiToken;
    }

    private static function createReadOnlyBigQueryConfig(?string $configId): NewWorkspaceConfig
    {
        return new NewWorkspaceConfig(
            StagingType::WorkspaceBigquery,
            'test-component',
            $configId,
            null,
            true,
            NetworkPolicy::SYSTEM,
            null,
        );
    }

    public function testGetExistingWorkspace(): void
    {
        $workspaceId = '123456';
        $workspaceData = [
            'id' => $workspaceId,
            'backendSize' => 'small',
            'connection' => [
                'backend' => 'snowflake',
                'host' => 'some-host',
                'warehouse' => 'some-warehouse',
                'database' => 'some-database',
                'schema' => 'some-schema',
                'user' => 'some-user',
                'loginType' => WorkspaceLoginType::DEFAULT->value,
            ],
        ];

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::once())
            ->method('getWorkspace')
            ->with((int) $workspaceId)
            ->willReturn($workspaceData);

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $workspace = $workspaceProvider->getExistingWorkspace($workspaceId, null);

        self::assertInstanceOf(Workspace::class, $workspace);
        self::assertSame($workspaceId, $workspace->getWorkspaceId());
        self::assertSame('small', $workspace->getBackendSize());
        self::assertSame('snowflake', $workspace->getBackendType());
    }

    public function testGetExistingWorkspaceWithCredentials(): void
    {
        $workspaceId = '123456';
        $workspaceData = [
            'id' => $workspaceId,
            'backendSize' => 'small',
            'connection' => [
                'backend' => 'snowflake',
                'host' => 'some-host',
                'warehouse' => 'some-warehouse',
                'database' => 'some-database',
                'schema' => 'some-schema',
                'user' => 'some-user',
                'loginType' => WorkspaceLoginType::DEFAULT->value,
            ],
        ];

        $credentialsData = [
            'password' => 'provided-password',
        ];

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::once())
            ->method('getWorkspace')
            ->with((int) $workspaceId)
            ->willReturn($workspaceData);

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $workspace = $workspaceProvider->getExistingWorkspace($workspaceId, $credentialsData);

        self::assertInstanceOf(WorkspaceWithCredentials::class, $workspace);
        self::assertSame($workspaceId, $workspace->getWorkspaceId());
        self::assertSame('small', $workspace->getBackendSize());
        self::assertSame('snowflake', $workspace->getBackendType());
        self::assertSame(
            [
                'host' => 'some-host',
                'warehouse' => 'some-warehouse',
                'database' => 'some-database',
                'schema' => 'some-schema',
                'user' => 'some-user',
                'password' => 'provided-password',
                'privateKey' => null,
                'account' => 'some-host',
            ],
            $workspace->getCredentials(),
        );
    }

    public function testResetWorkspaceCredentials(): void
    {
        $workspaceId = '123456';
        $workspaceData = [
            'id' => (int) $workspaceId,
            'connection' => [
                'backend' => 'snowflake',
                'host' => 'some-host',
                'warehouse' => 'some-warehouse',
                'database' => 'some-database',
                'schema' => 'some-schema',
                'user' => 'some-user',
            ],
        ];
        $resetCredentialsData = [
            'password' => '<PASSWORD>',
        ];

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::once())
            ->method('getWorkspace')
            ->with((int) $workspaceId)
            ->willReturn($workspaceData)
        ;
        $workspacesApiClient->expects(self::once())
            ->method('resetCredentials')
            ->with($workspaceId, new ResetCredentialsRequest())
            ->willReturn($resetCredentialsData)
        ;

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $returnedWorkspace = $workspaceProvider->resetWorkspaceCredentials($workspaceId);

        $workspaceData['connection'] = [
            ...$workspaceData['connection'],
            ...$resetCredentialsData,
        ];

        self::assertEquals(
            WorkspaceWithCredentials::createFromData($workspaceData),
            $returnedWorkspace,
        );
    }

    public function testResetWorkspaceCredentialsWithKeyPair(): void
    {
        $workspaceId = '123456';
        $workspaceData = [
            'id' => (int) $workspaceId,
            'connection' => [
                'backend' => 'snowflake',
                'loginType' => WorkspaceLoginType::SNOWFLAKE_SERVICE_KEYPAIR->value,
                'host' => 'some-host',
                'warehouse' => 'some-warehouse',
                'database' => 'some-database',
                'schema' => 'some-schema',
                'user' => 'some-user',
            ],
        ];

        $publicKey = 'new-public-key';
        $privateKey = 'new-private-key';

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient->expects(self::once())
            ->method('getWorkspace')
            ->with((int) $workspaceId)
            ->willReturn($workspaceData)
        ;
        $workspacesApiClient->expects(self::once())
            ->method('resetCredentials')
            ->with(
                $workspaceId,
                new ResetCredentialsRequest(
                    publicKey: $publicKey,
                ),
            );

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::once())
            ->method('generateKeyPair')
            ->willReturn(new PemKeyCertificatePair(
                privateKey: $privateKey,
                publicKey: $publicKey,
            ));

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $returnedWorkspace = $workspaceProvider->resetWorkspaceCredentials($workspaceId);

        $workspaceData['connection'] = [
            ...$workspaceData['connection'],
            'privateKey' => $privateKey,
        ];

        self::assertEquals(
            WorkspaceWithCredentials::createFromData($workspaceData),
            $returnedWorkspace,
        );
    }

    public function testCleanupWorkspace(): void
    {
        $workspaceId = '123456';

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient
            ->expects(self::once())
            ->method('deleteWorkspace')
            ->with((int) $workspaceId, [], true);

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        $workspaceProvider->cleanupWorkspace($workspaceId);
    }

    public function testCleanupNonExistentWorkspace(): void
    {
        $workspaceId = '123456';

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient
            ->expects(self::once())
            ->method('deleteWorkspace')
            ->with((int) $workspaceId, [], true)
            ->willThrowException(new ClientException('Workspace not found', 404));

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        // Should not throw an exception for 404 errors
        $workspaceProvider->cleanupWorkspace($workspaceId);
    }

    public function testCleanupWorkspaceWithError(): void
    {
        $workspaceId = '123456';

        $workspacesApiClient = $this->createMock(Workspaces::class);
        $workspacesApiClient
            ->expects(self::once())
            ->method('deleteWorkspace')
            ->with((int) $workspaceId, [], true)
            ->willThrowException(new ClientException('Some other error', 500));

        $componentsApiClient = $this->createMock(Components::class);
        $componentsApiClient->expects(self::never())->method(self::anything());

        $snowflakeKeypairGenerator = $this->createMock(SnowflakeKeypairGenerator::class);
        $snowflakeKeypairGenerator->expects(self::never())->method(self::anything());

        $workspaceProvider = new WorkspaceProvider(
            $workspacesApiClient,
            $componentsApiClient,
            $snowflakeKeypairGenerator,
        );

        // Should throw an exception for non-404 errors
        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Some other error');
        $workspaceProvider->cleanupWorkspace($workspaceId);
    }
}

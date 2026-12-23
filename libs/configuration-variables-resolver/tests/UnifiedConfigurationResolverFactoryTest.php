<?php

declare(strict_types=1);

namespace Keboola\ConfigurationVariablesResolver\Tests;

use Generator;
use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use Keboola\ConfigurationVariablesResolver\UnifiedConfigurationResolverFactory;
use Keboola\ConfigurationVariablesResolver\VaultVariablesApiClientConfiguration;
use Keboola\ServiceClient\ServiceClient;
use Keboola\StorageApi\BranchAwareClient;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;

class UnifiedConfigurationResolverFactoryTest extends TestCase
{
    private readonly Mockserver $variablesApiMock;

    protected function setUp(): void
    {
        $this->variablesApiMock = new Mockserver;
        $this->variablesApiMock->reset();
    }

    public function testResolveConfigurationWithSharedCodeAndVault(): void
    {
        $this->variablesApiMock->expect([
            'httpRequest' => [
                'method' => 'GET',
                'path' => '/variables/scoped/branch/branch-id',
                'headers' => [
                    'X-StorageApi-Token' => 'token',
                ],
            ],
            'httpResponse' => [
                'statusCode' => 200,
                'body' => json_encode([
                    [
                        'key' => 'vaultVariable',
                        'value' => 'vaultVariableValue',
                        'hash' => 'abcdef',
                    ],
                ], JSON_THROW_ON_ERROR),
            ],
        ]);

        $branchAwareClientMock = $this->createMock(BranchAwareClient::class);
        $branchAwareClientMock->expects(self::atLeastOnce())->method('apiGet')
            ->willReturnCallback(static fn($url) => match ($url) {
                'components/keboola.variables/configs/variablesId' => ['configuration' => [
                    'variables' => [
                        [
                            'name' => 'variable',
                            'type' => 'string',
                        ],
                    ],
                ]],
                'components/keboola.variables/configs/variablesId/rows/variablesRowId' => ['configuration' => [
                    'values' => [
                        [
                            'name' => 'variable',
                            'value' => 'variableValue',
                        ],
                    ],
                ]],
                'components/keboola.shared-code/configs/sharedCodeId/rows/sharedCodeRowId' => ['configuration' => [
                    'code_content' => [
                        '{{ variable }}',
                    ],
                ]],
                default => null,
            })
        ;

        $clientWrapperMock = $this->createMock(ClientWrapper::class);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchId')
            ->willReturn('branch-id');
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchClient')
            ->willReturn($branchAwareClientMock);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getToken')
            ->willReturn(new StorageApiToken([], 'token', AuthType::STORAGE_TOKEN));

        $unifiedVariablesResolver = $this->getFactory()->createResolver($clientWrapperMock);

        $results = $unifiedVariablesResolver->resolveConfiguration(
            [
                'variables_id' => 'variablesId',
                'variables_values_id' => 'variablesRowId',
                'parameters' => [
                    'parameter_with_variables' => '{{ variable }} {{ vault.vaultVariable }}',
                    'parameter_with_shared_code' => ['{{ sharedCodeRowId }}'], // resolved in arrays only
                ],
                'shared_code_id' => 'sharedCodeId',
                'shared_code_row_ids' => [
                    'sharedCodeRowId',
                ],
            ],
        );

        self::assertEquals(
            [
                'variables_id' => 'variablesId',
                'variables_values_id' => 'variablesRowId',
                'parameters' => [
                    'parameter_with_variables' => 'variableValue vaultVariableValue',
                    'parameter_with_shared_code' => ['variableValue'], // shared code must be resolved before variables
                ],
                'shared_code_id' => 'sharedCodeId',
                'shared_code_row_ids' => [
                    'sharedCodeRowId',
                ],
            ],
            $results->configuration, // we are working with only one configuration
        );
    }

    public function testResolveConfigurationVariableIdOverride(): void
    {
        $branchAwareClientMock = $this->createMock(BranchAwareClient::class);
        $branchAwareClientMock->expects(self::atLeastOnce())->method('apiGet')
            ->willReturnCallback(static fn($url) => match ($url) {
                'components/keboola.variables/configs/variablesId' => ['configuration' => [
                    'variables' => [
                        [
                            'name' => 'variable',
                            'type' => 'string',
                        ],
                    ],
                ]],
                'components/keboola.variables/configs/variablesId/rows/variablesRowIdOne' => ['configuration' => [
                    'values' => [
                        [
                            'name' => 'variable',
                            'value' => 'variableValueOne',
                        ],
                    ],
                ]],
                'components/keboola.variables/configs/variablesId/rows/variablesRowIdTwo' => ['configuration' => [
                    'values' => [
                        [
                            'name' => 'variable',
                            'value' => 'variableValueTwo',
                        ],
                    ],
                ]],
                default => null,
            })
        ;

        $clientWrapperMock = $this->createMock(ClientWrapper::class);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchId')
            ->willReturn('branch-id');
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchClient')
            ->willReturn($branchAwareClientMock);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getToken')
            ->willReturn(new StorageApiToken([], 'token', AuthType::STORAGE_TOKEN));

        $unifiedVariablesResolver = $this->getFactory()->createResolver(
            $clientWrapperMock,
            variableValuesId: 'variablesRowIdTwo',
        );

        $results = $unifiedVariablesResolver->resolveConfiguration(
            [
                'variables_id' => 'variablesId',
                'variables_values_id' => 'variablesRowIdOne',
                'parameters' => [
                    'parameter_with_variables' => '{{ variable }}',
                ],
            ],
        );

        self::assertEquals(
            [
                'variables_id' => 'variablesId',
                'variables_values_id' => 'variablesRowIdOne',
                'parameters' => [
                    'parameter_with_variables' => 'variableValueTwo',
                ],
            ],
            $results->configuration, // we are working with only one configuration
        );
    }

    public function testResolveConfigurationVariableDataOverride(): void
    {
        $branchAwareClientMock = $this->createMock(BranchAwareClient::class);
        $branchAwareClientMock->expects(self::atLeastOnce())->method('apiGet')
            ->willReturn(['configuration' => []]);

        $clientWrapperMock = $this->createMock(ClientWrapper::class);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchId')
            ->willReturn('branch-id');
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchClient')
            ->willReturn($branchAwareClientMock);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getToken')
            ->willReturn(new StorageApiToken([], 'token', AuthType::STORAGE_TOKEN));

        $unifiedVariablesResolver = $this->getFactory()->createResolver(
            $clientWrapperMock,
            variableValuesData: [
                'values' => [
                    [
                        'name' => 'inlinedVariable',
                        'value' => 'variableValue',
                    ],
                ],
            ],
        );

        $results = $unifiedVariablesResolver->resolveConfiguration(
            [
                'variables_id' => 'variablesId', // must be present even for inlined variables
                'parameters' => [
                    'parameter_with_variables' => '{{ inlinedVariable }}',
                ],
            ],
        );

        self::assertEquals(
            [
                'variables_id' => 'variablesId',
                'parameters' => [
                    'parameter_with_variables' => 'variableValue',

                ],
            ],
            $results->configuration, // we are working with only one configuration
        );
    }

    /**
     * @return Generator<string, array{AuthType, array<string, string>}>
     */
    public static function vaultAuthProvider(): Generator
    {
        yield 'storage token' => [
            AuthType::STORAGE_TOKEN,
            ['X-StorageApi-Token' => 'token', '!Authorization' => '', '!X-KBC-ProjectId' => ''],
        ];
        yield 'bearer' => [
            AuthType::BEARER,
            ['Authorization' => 'Bearer token', 'X-KBC-ProjectId' => '123', '!X-StorageApi-Token' => ''],
        ];
    }

    /**
     * @dataProvider vaultAuthProvider
     * @param array<string, string> $expectedHeaders
     */
    public function testVaultRequestUsesCallerCredential(AuthType $authType, array $expectedHeaders): void
    {
        $this->variablesApiMock->expect([
            'httpRequest' => [
                'method' => 'GET',
                'path' => '/variables/scoped/branch/branch-id',
                'headers' => $expectedHeaders,
            ],
            'httpResponse' => [
                'statusCode' => 200,
                'body' => json_encode([
                    ['key' => 'vaultVariable', 'value' => 'vaultVariableValue', 'hash' => 'abcdef'],
                ], JSON_THROW_ON_ERROR),
            ],
        ]);

        $branchAwareClientMock = $this->createMock(BranchAwareClient::class);
        $branchAwareClientMock->expects(self::never())->method('apiGet');

        $clientWrapperMock = $this->createMock(ClientWrapper::class);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchId')->willReturn('branch-id');
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchClient')
            ->willReturn($branchAwareClientMock);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getToken')->willReturn(
            new StorageApiToken(['owner' => ['id' => 123]], 'token', $authType),
        );

        $results = $this->getFactory()->createResolver($clientWrapperMock)->resolveConfiguration(
            ['parameters' => ['p' => '{{ vault.vaultVariable }}']],
        );

        self::assertSame('vaultVariableValue', $results->configuration['parameters']['p']);
    }

    public function testVaultRequestUsesInjectedAuthenticator(): void
    {
        $this->variablesApiMock->expect([
            'httpRequest' => [
                'method' => 'GET',
                'path' => '/variables/scoped/branch/branch-id',
                'headers' => ['Authorization' => 'Bearer injected', '!X-StorageApi-Token' => ''],
            ],
            'httpResponse' => [
                'statusCode' => 200,
                'body' => json_encode([
                    ['key' => 'vaultVariable', 'value' => 'vaultVariableValue', 'hash' => 'abcdef'],
                ], JSON_THROW_ON_ERROR),
            ],
        ]);

        $clientWrapperMock = $this->createMock(ClientWrapper::class);
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchId')->willReturn('branch-id');
        $clientWrapperMock->expects(self::atLeastOnce())->method('getBranchClient')
            ->willReturn($this->createMock(BranchAwareClient::class));
        $clientWrapperMock->expects(self::never())->method('getToken');

        $results = $this->getFactory()
            ->createResolver($clientWrapperMock, vaultAuthenticator: new BearerTokenAuthenticator('injected'))
            ->resolveConfiguration(['parameters' => ['p' => '{{ vault.vaultVariable }}']]);

        self::assertSame('vaultVariableValue', $results->configuration['parameters']['p']);
    }

    private function getFactory(): UnifiedConfigurationResolverFactory
    {
        $serviceClient = $this->createMock(ServiceClient::class);
        $serviceClient->expects(self::atLeastOnce())->method('getVaultUrl')
            ->willReturn($this->variablesApiMock->getServerUrl());

        return new UnifiedConfigurationResolverFactory(
            $serviceClient,
            new VaultVariablesApiClientConfiguration(),
            new NullLogger,
        );
    }
}

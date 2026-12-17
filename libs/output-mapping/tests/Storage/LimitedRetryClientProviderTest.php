<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Tests\Storage;

use Generator;
use Keboola\OutputMapping\Storage\LimitedRetryClientProvider;
use Keboola\StorageApi\Options\BackendConfiguration;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use PHPUnit\Framework\TestCase;

class LimitedRetryClientProviderTest extends TestCase
{
    /**
     * @dataProvider provideRetries
     */
    public function testClientKeepsTheOptionsAndLimitsRetries(?int $configured, int $expected): void
    {
        $clientWrapper = new ClientWrapper(
            (new ClientOptions('https://storage.example.com', 'dummy-token'))
                ->setAuthType(AuthType::STORAGE_TOKEN)
                ->setRunId('run-1')
                ->setBackendConfiguration(new BackendConfiguration('context-1'))
                ->setBackoffMaxTries($configured),
        );

        $client = (new LimitedRetryClientProvider($clientWrapper))->getClient();

        self::assertSame($expected, $client->getBackoffMaxTries());
        self::assertSame('dummy-token', $client->token);
        self::assertSame('https://storage.example.com', $client->getApiUrl());
        self::assertSame('run-1', $client->getRunId());
        // the client of the job is not affected
        self::assertNotSame($clientWrapper->getTableAndFileStorageClient(), $client);
        self::assertSame($configured, $clientWrapper->getClientOptionsReadOnly()->getBackoffMaxTries());
    }

    public function provideRetries(): Generator
    {
        yield 'more than the limit' => [20, 5];
        yield 'less than the limit' => [1, 1];
        yield 'not configured' => [null, 5];
    }

    public function testClientIsCreatedOnFirstUseAndReused(): void
    {
        $clientWrapper = $this->createMock(ClientWrapper::class);
        $clientWrapper->expects(self::once())
            ->method('getClientOptionsReadOnly')
            ->willReturn(
                (new ClientOptions('https://storage.example.com', 'dummy-token'))
                    ->setAuthType(AuthType::STORAGE_TOKEN),
            );

        $provider = new LimitedRetryClientProvider($clientWrapper);

        self::assertSame($provider->getClient(), $provider->getClient());
    }
}

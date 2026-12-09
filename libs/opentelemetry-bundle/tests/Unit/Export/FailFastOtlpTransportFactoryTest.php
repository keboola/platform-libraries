<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Generator;
use Keboola\OpenTelemetryBundle\Export\FailFastOtlpTransportFactory;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\StalledServer;
use OpenTelemetry\SDK\Common\Http\Psr\Client\Discovery;
use OpenTelemetry\SDK\Common\Http\Psr\Client\Discovery\DiscoveryInterface;
use OpenTelemetry\SDK\Common\Http\Psr\Client\Discovery\Guzzle;
use OpenTelemetry\SDK\Common\Http\Psr\Client\Discovery\Symfony as SymfonyDiscovery;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Throwable;

class FailFastOtlpTransportFactoryTest extends TestCase
{
    use SetsEnvironment;

    /** The timeout the SDK passes when the environment sets none. */
    private const SDK_DEFAULT_TIMEOUT = 10.0;

    public function testACommandWaits3SecondsAndTriesOnceByDefault(): void
    {
        $server = new StalledServer();

        $seconds = $this->exportTo($server, self::SDK_DEFAULT_TIMEOUT);

        self::assertGreaterThanOrEqual(2.99, $seconds);
        self::assertLessThan(3.5, $seconds);
        self::assertSame(1, $server->countConnections());
    }

    public function testAWorkerOfRoadRunnerWaits200MillisecondsByDefault(): void
    {
        $this->setEnvironment('RR_MODE', 'http');
        $server = new StalledServer();

        $seconds = $this->exportTo($server, self::SDK_DEFAULT_TIMEOUT);

        self::assertGreaterThanOrEqual(0.19, $seconds);
        self::assertLessThan(0.45, $seconds);
        self::assertSame(1, $server->countConnections());
    }

    public static function timeoutVariableProvider(): Generator
    {
        yield 'generic' => ['OTEL_EXPORTER_OTLP_TIMEOUT'];
        yield 'traces' => ['OTEL_EXPORTER_OTLP_TRACES_TIMEOUT'];
    }

    #[DataProvider('timeoutVariableProvider')]
    public function testKeepsTheTimeoutSetInTheEnvironment(string $variable): void
    {
        $this->setEnvironment($variable, '600');
        $server = new StalledServer();

        $seconds = $this->exportTo($server, 0.6);

        self::assertGreaterThanOrEqual(0.59, $seconds);
        self::assertLessThan(0.95, $seconds);
        self::assertSame(1, $server->countConnections());
    }

    public static function clientProvider(): Generator
    {
        yield 'Guzzle' => [new Guzzle()];
        yield 'Symfony HttpClient' => [new SymfonyDiscovery()];
    }

    #[DataProvider('clientProvider')]
    public function testTheTimeoutReachesEachClient(DiscoveryInterface $client): void
    {
        $this->setEnvironment('RR_MODE', 'http');
        Discovery::setDiscoverers([$client]);
        $server = new StalledServer();

        try {
            $seconds = $this->exportTo($server, self::SDK_DEFAULT_TIMEOUT);
        } finally {
            Discovery::reset();
        }

        self::assertGreaterThanOrEqual(0.19, $seconds);
        self::assertLessThan(0.45, $seconds);
        self::assertSame(1, $server->countConnections());
    }

    private function exportTo(StalledServer $server, float $timeout): float
    {
        $transport = (new FailFastOtlpTransportFactory())->create(
            $server->url('/v1/traces'),
            'application/x-protobuf',
            timeout: $timeout,
        );

        $start = hrtime(true);
        try {
            $transport->send('payload')->await();
            self::fail('The export to a server that never answers must fail');
        } catch (Throwable $e) {
            self::assertStringContainsString('Export retry limit exceeded', $e->getMessage());
        }

        return (hrtime(true) - $start) / 1_000_000_000;
    }
}

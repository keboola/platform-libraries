<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use Keboola\OpenTelemetryBundle\Tests\Support\StalledServer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The settings of the SDK layer are read once, while Composer loads the package. A .env file that a service loads
 * later, and putenv() after that, do not count.
 */
class LateSettingsTest extends TestCase
{
    private const CANARY = 'cnry0123456789abcdef01234567';

    public static function lateSettingProvider(): Generator
    {
        yield '.env line' => [['DOTENV_LINES' => 'KBC_OTEL_REDACTION=off']];
        yield '.env line with quotes' => [['DOTENV_LINES' => 'KBC_OTEL_REDACTION="off"']];
        yield '.env line over a variable of the environment' => [
            ['DOTENV_LINES' => 'KBC_OTEL_REDACTION=off', 'KBC_OTEL_REDACTION' => 'on'],
        ];
        yield 'putenv' => [['LATE_PUTENV' => 'KBC_OTEL_REDACTION=off']];
        yield '.env line with an area' => [['DOTENV_LINES' => 'KBC_OTEL_REDACTION=sql']];
        yield '.env line with areas' => [['DOTENV_LINES' => 'KBC_OTEL_REDACTION=sql,token']];
        yield 'putenv with an area' => [['LATE_PUTENV' => 'KBC_OTEL_REDACTION=sql']];
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('lateSettingProvider')]
    public function testRedactionStaysOnWhenTheSettingComesLate(array $environment): void
    {
        self::assertFalse($this->exportsCanary($environment));
    }

    public function testRedactionIsOffWhenTheEnvironmentSaysSoFromTheStart(): void
    {
        self::assertTrue($this->exportsCanary(['KBC_OTEL_REDACTION' => 'off']));
    }

    public function testTheAreasOfTheEnvironmentFromTheStartApply(): void
    {
        self::assertTrue($this->exportsCanary(['KBC_OTEL_REDACTION' => 'sql']));
        self::assertFalse($this->exportsCanary(['KBC_OTEL_REDACTION' => 'url']));
    }

    public function testTheBreakerStaysOnWhenTheSettingComesLate(): void
    {
        $server = new StalledServer();

        $process = PhpProcess::run('breaker-late-settings', [
            'DOTENV_LINES' => 'KBC_OTEL_EXPORT_BREAKER=off',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $server->url(),
        ]);

        self::assertSame('done', $process->output, $process->errorOutput);
        // the second export is skipped: the breaker is on
        self::assertSame(1, $server->countConnections());
    }

    /**
     * @param array<string, string> $environment
     */
    private function exportsCanary(array $environment): bool
    {
        $collector = new Collector();
        $process = PhpProcess::run('late-settings', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_TRACES_EXPORTER' => 'otlp',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'OTEL_EXPORTER_OTLP_TIMEOUT' => '5000',
            'PROBE_SECRET' => self::CANARY,
        ]);

        self::assertSame('done', $process->output, $process->errorOutput);
        self::assertNotSame([], $collector->spanNames(), 'The span was not exported');

        return str_contains($collector->payload(), self::CANARY);
    }
}

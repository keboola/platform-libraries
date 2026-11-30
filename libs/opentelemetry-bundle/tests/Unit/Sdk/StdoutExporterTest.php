<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The exporters that write spans to the output, from where they reach the logs of a service.
 */
class StdoutExporterTest extends TestCase
{
    public static function exporterProvider(): Generator
    {
        yield 'console' => ['console'];
        yield 'otlp/stdout' => ['otlp/stdout'];
    }

    #[DataProvider('exporterProvider')]
    public function testWritesRedactedSpans(string $exporter): void
    {
        $process = PhpProcess::run('secret-span', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_TRACES_EXPORTER' => $exporter,
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringContainsString('https:', $process->output);
        self::assertStringContainsString('host.test', $process->output);
        self::assertStringNotContainsString('SECRET-CANARY', $process->output);
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Generator;
use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Export\RedactingSpanExporter;
use Keboola\OpenTelemetryBundle\Sdk\ExportSettings;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\API\Trace\SpanKind;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class RedactionSwitchTest extends TestCase
{
    use SetsEnvironment;

    private const CANARY = 'cnry0123456789abcdef01234567';
    private const WARNING = RedactingSpanExporter::OFF_WARNING;

    protected function setUp(): void
    {
        parent::setUp();
        // the settings are read once, and the tests set them after that
        ExportSettings::reset();
    }

    protected function tearDown(): void
    {
        ExportSettings::reset();
        Logging::reset();
        parent::tearDown();
    }

    public function testRedactsByDefault(): void
    {
        self::assertFalse(str_contains($this->exportCanary(null), self::CANARY));
    }

    public static function onProvider(): Generator
    {
        foreach (['on', 'true', '1', 'yes', 'ON'] as $value) {
            yield 'value ' . $value => [$value];
        }
    }

    #[DataProvider('onProvider')]
    public function testRedactsWhenOn(string $value): void
    {
        self::assertFalse(str_contains($this->exportCanary($value), self::CANARY));
    }

    public static function offProvider(): Generator
    {
        foreach (['off', 'false', '0', 'no', 'OFF'] as $value) {
            yield 'value ' . $value => [$value];
        }
    }

    #[DataProvider('offProvider')]
    public function testExportsThePlantedCanaryWhenOff(string $value): void
    {
        self::assertTrue(str_contains($this->exportCanary($value), self::CANARY));
    }

    public function testAnInvalidValueWarnsAndKeepsRedactionOn(): void
    {
        $this->setEnvironment('OTEL_PHP_AUTOLOAD_ENABLED', 'true');
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);

        self::assertFalse(str_contains($this->exportCanary('sometimes'), self::CANARY));

        self::assertStringContainsString('KBC_OTEL_REDACTION', (string) json_encode($log->records));
    }

    public function testWarnsOnceWhenOff(): void
    {
        $process = PhpProcess::run(
            'redaction',
            ['KBC_OTEL_REDACTION' => 'off', 'OTEL_PHP_LOG_DESTINATION' => 'stderr'],
        );

        self::assertSame('done', $process->output, $process->errorOutput);
        self::assertSame(1, substr_count($process->errorOutput, self::WARNING), $process->errorOutput);
    }

    public function testDoesNotWarnWhenOn(): void
    {
        $process = PhpProcess::run('redaction', ['OTEL_PHP_LOG_DESTINATION' => 'stderr']);

        self::assertSame('done', $process->output, $process->errorOutput);
        self::assertStringNotContainsString('redaction', $process->errorOutput);
    }

    public function testAnInvalidValueWarnsOnceAboutTheValue(): void
    {
        $process = PhpProcess::run(
            'redaction',
            [
                'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
                'KBC_OTEL_REDACTION' => 'maybe',
                'OTEL_PHP_LOG_DESTINATION' => 'stderr',
            ],
        );

        self::assertSame(1, substr_count($process->errorOutput, 'KBC_OTEL_REDACTION'), $process->errorOutput);
        self::assertStringNotContainsString(self::WARNING, $process->errorOutput);
    }

    private function exportCanary(?string $switch): string
    {
        $collector = new Collector();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $collector->url());
        if ($switch !== null) {
            $this->setEnvironment('KBC_OTEL_REDACTION', $switch);
        }
        $recorder = new SpanRecorder();
        $recorder->span('GET')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttribute('url.full', 'http://user:' . self::CANARY . '@host.test/' . self::CANARY)
            ->startSpan()
            ->end();

        self::assertTrue((new OtlpSpanExporterFactory())->create()->export($recorder->finishedSpans())->await());

        return $collector->payload();
    }
}

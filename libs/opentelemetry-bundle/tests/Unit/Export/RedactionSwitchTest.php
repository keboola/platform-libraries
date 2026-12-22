<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Generator;
use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Sdk\ExportSettings;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class RedactionSwitchTest extends TestCase
{
    use SetsEnvironment;

    private const CANARY = 'cnry0123456789abcdef01234567';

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
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);

        self::assertFalse(str_contains($this->exportCanary('sometimes'), self::CANARY));

        self::assertStringContainsString('KBC_OTEL_REDACTION', (string) json_encode($log->records));
    }

    public static function supportedValueProvider(): Generator
    {
        yield 'off' => ['off'];
        yield 'one area' => ['sql'];
        yield 'a list' => ['sql, url'];
        yield 'every area' => ['url,error,header,sql,token,process'];
    }

    #[DataProvider('supportedValueProvider')]
    public function testASupportedValueDoesNotWarn(string $value): void
    {
        $process = PhpProcess::run('redaction', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'KBC_OTEL_REDACTION' => $value,
            'OTEL_PHP_LOG_DESTINATION' => 'stderr',
        ]);

        self::assertSame('done', $process->output, $process->errorOutput);
        self::assertStringNotContainsString('KBC_OTEL_REDACTION', $process->errorOutput);
        self::assertStringNotContainsString('redaction', $process->errorOutput);
    }

    public function testDoesNotWarnWhenOn(): void
    {
        $process = PhpProcess::run('redaction', ['OTEL_PHP_LOG_DESTINATION' => 'stderr']);

        self::assertSame('done', $process->output, $process->errorOutput);
        self::assertStringNotContainsString('redaction', $process->errorOutput);
    }

    public static function unknownValueProvider(): Generator
    {
        yield 'a word' => ['maybe'];
        yield 'an unknown area' => ['sql,cnryunknown0area'];
        yield 'on in a list' => ['on,sql'];
    }

    #[DataProvider('unknownValueProvider')]
    public function testAnUnknownValueWarnsOnceWhenTheExporterIsBuilt(string $value): void
    {
        $process = PhpProcess::run('redaction', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'KBC_OTEL_REDACTION' => $value,
            'OTEL_PHP_LOG_DESTINATION' => 'stderr',
        ]);

        self::assertSame('done', $process->output, $process->errorOutput);
        self::assertSame(1, substr_count($process->errorOutput, 'KBC_OTEL_REDACTION'), $process->errorOutput);
        self::assertStringContainsString('url, error, header, sql, token, process', $process->errorOutput);
        // the value is not repeated: it could be anything
        self::assertStringNotContainsString('cnryunknown0area', $process->errorOutput);
    }

    public static function iniValueProvider(): Generator
    {
        yield 'a list' => ['KBC_OTEL_REDACTION=sql,url', 0];
        yield 'an unknown area' => ['KBC_OTEL_REDACTION=sql,urll', 1];
        yield 'an unquoted off, which php.ini makes empty' => ['KBC_OTEL_REDACTION=off', 1];
        yield 'a quoted off' => ['KBC_OTEL_REDACTION="off"', 0];
        yield 'zero' => ['KBC_OTEL_REDACTION=0', 0];
    }

    #[DataProvider('iniValueProvider')]
    public function testReadsTheValueFromPhpIni(string $setting, int $warnings): void
    {
        $process = PhpProcess::run(
            'redaction',
            ['OTEL_PHP_AUTOLOAD_ENABLED' => 'true', 'OTEL_PHP_LOG_DESTINATION' => 'stderr'],
            [$setting],
        );

        self::assertSame('done', $process->output, $process->errorOutput);
        self::assertSame($warnings, substr_count($process->errorOutput, 'KBC_OTEL_REDACTION'), $process->errorOutput);
    }

    public static function iniAreaProvider(): Generator
    {
        yield 'without the url area' => ['KBC_OTEL_REDACTION=sql', true];
        yield 'with the url area' => ['KBC_OTEL_REDACTION=url', false];
        yield 'off' => ['KBC_OTEL_REDACTION="off"', true];
    }

    #[DataProvider('iniAreaProvider')]
    public function testTheAreasOfPhpIniApply(string $setting, bool $exported): void
    {
        $process = PhpProcess::run(
            'secret-span',
            ['OTEL_PHP_AUTOLOAD_ENABLED' => 'true', 'OTEL_TRACES_EXPORTER' => 'console'],
            [$setting],
        );

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringContainsString('host.test', $process->output);
        self::assertSame($exported, str_contains($process->output, 'SECRET-CANARY'));
    }

    private function exportCanary(?string $switch): string
    {
        $collector = new Collector();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $collector->url());
        if ($switch !== null) {
            $this->setEnvironment('KBC_OTEL_REDACTION', $switch);
        }
        $recorder = new SpanRecorder();
        $unit = $recorder->span('unit')->startSpan();
        $recorder->span('GET')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setParent($unit->storeInContext(Context::getRoot()))
            ->setAttribute('url.full', 'http://user:' . self::CANARY . '@host.test/jobs?token=' . self::CANARY)
            ->startSpan()
            ->end();
        $unit->end();

        self::assertTrue((new OtlpSpanExporterFactory())->create()->export($recorder->finishedSpans())->await());

        return $collector->payload();
    }
}

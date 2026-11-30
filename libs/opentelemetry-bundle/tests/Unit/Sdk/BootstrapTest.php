<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Sdk\WallClock;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use OpenTelemetry\API\Common\Time\SystemClock;
use OpenTelemetry\Contrib\Otlp\SpanExporterFactory;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class BootstrapTest extends TestCase
{
    public static function enabledProvider(): Generator
    {
        yield 'nothing set' => [[]];
        yield 'autoload enabled' => [['OTEL_PHP_AUTOLOAD_ENABLED' => 'true']];
        yield 'SDK explicitly enabled' => [['OTEL_SDK_DISABLED' => 'false']];
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('enabledProvider')]
    public function testLoadingThePackageConfiguresTheSdk(array $environment): void
    {
        $process = PhpProcess::run('bootstrap', $environment);

        self::assertSame(
            [
                'factory' => OtlpSpanExporterFactory::class,
                'factoryAfterRegistrar' => OtlpSpanExporterFactory::class,
                'clock' => WallClock::class,
                'hasPropagatorDefault' => true,
            ],
            $process->result(),
        );
        self::assertSame('', $process->errorOutput);
    }

    public function testDoesNothingWhenTheSdkIsDisabled(): void
    {
        $process = PhpProcess::run('bootstrap', ['OTEL_SDK_DISABLED' => 'true']);

        self::assertSame(
            [
                'factory' => SpanExporterFactory::class,
                'factoryAfterRegistrar' => SpanExporterFactory::class,
                'clock' => SystemClock::class,
                'hasPropagatorDefault' => false,
            ],
            $process->result(),
        );
    }

    public static function unsupportedProvider(): Generator
    {
        yield 'automatic root span' => ['OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN', 'true'];
        yield 'configuration file' => ['OTEL_CONFIG_FILE', '/nonexistent/otel.yaml'];
    }

    #[DataProvider('unsupportedProvider')]
    public function testWarnsAboutASettingThatBypassesRedaction(string $variable, string $value): void
    {
        $process = PhpProcess::run('bootstrap', ['OTEL_PHP_AUTOLOAD_ENABLED' => 'true', $variable => $value]);

        self::assertStringContainsString(
            $variable . ' is not supported: spans can be exported without redaction',
            $process->errorOutput,
        );
    }

    public function testDoesNotWarnWhenTheAutomaticRootSpanIsOff(): void
    {
        $process = PhpProcess::run('bootstrap', ['OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN' => 'false']);

        self::assertStringNotContainsString('is not supported', $process->errorOutput);
    }
}

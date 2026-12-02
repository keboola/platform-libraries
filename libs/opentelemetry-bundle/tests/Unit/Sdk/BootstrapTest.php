<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Sdk\WallClock;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use Keboola\OpenTelemetryBundle\Tests\Support\WebServer;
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

    public static function bypassProvider(): Generator
    {
        $cli = 'OTEL_PHP_TRANSACTION_SPAN_ENABLED_CLI';
        $web = 'OTEL_PHP_TRANSACTION_SPAN_ENABLED';
        $alias = 'OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN';

        yield 'command line, transaction span' => [false, [$cli => 'true'], $cli];
        yield 'command line, switch of web requests' => [false, [$web => 'true'], null];
        yield 'command line, deprecated switch of web requests' => [false, [$alias => 'true'], null];
        yield 'command line, off' => [false, [$cli => 'false'], null];
        yield 'web, transaction span' => [true, [$web => 'true'], $web];
        yield 'web, deprecated switch' => [true, [$alias => 'true'], $alias];
        yield 'web, the new switch wins over the deprecated one' => [true, [$web => 'false', $alias => 'true'], null];
        yield 'web, both on' => [true, [$web => 'true', $alias => 'false'], $web];
        yield 'web, switch of the command line' => [true, [$cli => 'true'], null];
        yield 'web, nothing set' => [true, [], null];
    }

    /**
     * The SDK builds its exporter for such a span before the package is loaded.
     *
     * @param array<string, string> $environment
     */
    #[DataProvider('bypassProvider')]
    public function testWarnsWhenTheTransactionSpanBypassesRedaction(
        bool $web,
        array $environment,
        ?string $variable,
    ): void {
        $environment += ['OTEL_PHP_AUTOLOAD_ENABLED' => 'true', 'OTEL_TRACES_EXPORTER' => 'none'];
        $log = $web ? $this->requestLog($environment) : PhpProcess::run('bootstrap', $environment)->errorOutput;

        if ($variable === null) {
            self::assertStringNotContainsString('without redaction', $log);

            return;
        }
        self::assertStringContainsString(
            $variable . ' is not supported: spans can be exported without redaction',
            $log,
        );
        self::assertStringContainsString('A span is already active while Composer loads the package', $log);
    }

    public function testDoesNotWarnAboutTheTransactionSpanWhenTheSdkIsNotLoaded(): void
    {
        $process = PhpProcess::run('bootstrap', ['OTEL_PHP_TRANSACTION_SPAN_ENABLED_CLI' => 'true']);

        self::assertStringNotContainsString('without redaction', $process->errorOutput);
    }

    public function testWarnsWhenASpanIsAlreadyActive(): void
    {
        $process = PhpProcess::run('active-span');

        self::assertStringContainsString(
            'A span is already active while Composer loads the package: spans can be exported without redaction',
            $process->errorOutput,
        );
    }

    public function testWarnsAboutAConfigurationFile(): void
    {
        $process = PhpProcess::run('bootstrap', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_CONFIG_FILE' => '/nonexistent/otel.yaml',
        ]);

        self::assertStringContainsString(
            'OTEL_CONFIG_FILE is not supported: spans can be exported without redaction',
            $process->errorOutput,
        );
    }

    public function testDoesNotWarnAboutAConfigurationFileWhileTracingIsOff(): void
    {
        $process = PhpProcess::run('bootstrap', ['OTEL_CONFIG_FILE' => '/nonexistent/otel.yaml']);

        self::assertStringNotContainsString('OTEL_CONFIG_FILE', $process->errorOutput);
    }

    /**
     * @param array<string, string> $environment
     */
    private function requestLog(array $environment): string
    {
        $server = new WebServer(__DIR__ . '/../../Support/app/web-clock.php', $environment);
        file_get_contents($server->url());

        return $server->errorOutput();
    }
}

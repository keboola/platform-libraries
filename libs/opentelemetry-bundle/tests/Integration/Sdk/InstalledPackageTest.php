<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Sdk\WallClock;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Filesystem\Filesystem;

/**
 * The package as a service installs it: a dependency, whose files Composer loads in the order of the
 * dependencies, and not last as the files of a root package. Needs access to Packagist.
 */
class InstalledPackageTest extends TestCase
{
    private string $project;

    protected function setUp(): void
    {
        parent::setUp();
        $this->project = sys_get_temp_dir() . '/installed-package-' . bin2hex(random_bytes(6));
    }

    protected function tearDown(): void
    {
        (new Filesystem())->remove($this->project);
        parent::tearDown();
    }

    public static function spiPluginProvider(): Generator
    {
        yield 'with the SPI plugin' => [true];
        // the SDK does not find the span suppression strategies then, unless the package registers them
        yield 'without the SPI plugin' => [false];
        yield 'with the SPI plugin not listed in allow-plugins' => [null];
    }

    #[DataProvider('spiPluginProvider')]
    public function testTheInstalledPackageConfiguresTheSdk(?bool $spiPlugin): void
    {
        $this->installProject($spiPlugin);
        $autoload = $this->project . '/vendor/autoload.php';

        self::assertSame(
            [
                'factory' => OtlpSpanExporterFactory::class,
                'factoryAfterRegistrar' => OtlpSpanExporterFactory::class,
                'clock' => WallClock::class,
                'hasPropagatorDefault' => true,
            ],
            PhpProcess::run('bootstrap', [], [], $autoload)->result(),
        );

        $collector = new Collector();
        $process = PhpProcess::run(
            'telemetry',
            [
                'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
                'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
                'COLLECTOR_DIRECTORY' => $collector->directory(),
            ],
            [],
            $autoload,
        );

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame(
            [
                'propagators' => ['traceparent', 'tracestate'],
                'recordsUnsampledCaller' => true,
                'recordsRootClient' => false,
                'recordsNestedClient' => false,
                'requestsDuringWork' => 0,
            ],
            $process->result(),
        );
        self::assertSame(['/v1/traces'], $collector->requestPaths());
        $spans = array_column($collector->spans(), null, 'name');
        self::assertArrayNotHasKey('PDO::prepare', $spans);
        self::assertSame(
            'SELECT ? AS value WHERE ? = ?',
            $spans['PDOStatement::execute']['attributes']['db.query.text'],
        );
        self::assertStringNotContainsString('SECRET-CANARY', $collector->payload());
    }

    public function testTheInstalledPackageTracesMarkedMethods(): void
    {
        $this->installProject(true);
        $collector = new Collector();

        $process = PhpProcess::run(
            'with-span',
            ['OTEL_PHP_AUTOLOAD_ENABLED' => 'true', 'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url()],
            [],
            $this->project . '/vendor/autoload.php',
        );

        self::assertSame(
            [
                'preHandler' => 'Keboola\OpenTelemetryBundle\Tracing\withSpanPre',
                'postHandler' => 'Keboola\OpenTelemetryBundle\Tracing\withSpanPost',
                'spanLeft' => false,
            ],
            $process->result(),
        );
        $spans = $collector->spans();
        self::assertSame(['attribute work'], array_column($spans, 'name'), $process->errorOutput);
        self::assertSame('keboola.opentelemetry_bundle.with_span', $spans[0]['scope']);
        self::assertSame('the work failed', $spans[0]['status']['message'] ?? null);
    }

    public function testTheInstalledPackageAloneTracesGuzzleCalls(): void
    {
        $this->installProject(true);
        $collector = new Collector();

        $process = PhpProcess::run(
            'guzzle',
            [
                'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
                'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
                'TEST_URL' => $collector->url() . '/fail',
            ],
            [],
            $this->project . '/vendor/autoload.php',
        );

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertEqualsCanonicalizing(['GET', 'handle'], array_column($collector->spans(), 'name'));
    }

    public function testTheInstalledPackageDescribesTheSpanOfAReceivedMessage(): void
    {
        $this->installProject(true, ['symfony/messenger' => '^6.4.3 || ^7.4 || ^8.0']);
        $collector = new Collector();

        $process = PhpProcess::run(
            'messenger-installed',
            ['OTEL_PHP_AUTOLOAD_ENABLED' => 'true', 'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url()],
            [],
            $this->project . '/vendor/autoload.php',
        );

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertSame(['CONSUME stdClass'], array_column($spans, 'name'), $process->errorOutput);
        self::assertSame(
            [
                'messaging.operation.type' => 'process',
                'messaging.operation.name' => 'process',
                'messaging.destination.name' => 'async',
            ],
            array_filter(
                $spans[0]['attributes'],
                static fn(string $key): bool => str_starts_with($key, 'messaging.'),
                ARRAY_FILTER_USE_KEY,
            ),
        );
    }

    /**
     * @param array<string, string> $require
     */
    private function installProject(?bool $spiPlugin, array $require = []): void
    {
        $filesystem = new Filesystem();
        $filesystem->dumpFile($this->project . '/composer.json', json_encode([
            'repositories' => [[
                'type' => 'path',
                'url' => dirname(__DIR__, 3),
                'options' => ['versions' => ['keboola/opentelemetry-bundle' => 'dev-tested']],
            ]],
            'require' => [
                'keboola/opentelemetry-bundle' => 'dev-tested',
            ] + $require,
            'minimum-stability' => 'stable',
            'config' => [
                'allow-plugins' => ['php-http/discovery' => false]
                    + ($spiPlugin === null ? [] : ['tbachert/spi' => $spiPlugin]),
            ],
        ], JSON_THROW_ON_ERROR));

        exec(
            sprintf(
                // a home of its own, so no globally installed plugin takes part
                'COMPOSER_HOME=%1$s composer install --working-dir=%2$s --no-interaction --no-progress 2>&1',
                escapeshellarg($this->project . '/composer-home'),
                escapeshellarg($this->project),
            ),
            $output,
            $exitCode,
        );
        self::assertSame(0, $exitCode, implode("\n", $output));
    }
}

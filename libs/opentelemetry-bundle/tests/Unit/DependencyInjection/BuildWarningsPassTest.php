<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use Generator;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\BuildWarningsPass;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Unit\TestKernel;
use OpenTelemetry\API\Behavior\Internal\Logging;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\Filesystem\Filesystem;

class BuildWarningsPassTest extends TestCase
{
    private const PROTOBUF = 'The PHP extension protobuf is not loaded, the export of spans costs much more CPU';
    private const GUZZLE = 'guzzlehttp/guzzle is installed without open-telemetry/opentelemetry-auto-guzzle: '
        . 'Guzzle calls get no span and send no trace headers';

    private ArrayLogWriter $log;

    protected function setUp(): void
    {
        parent::setUp();

        $this->log = new ArrayLogWriter();
        Logging::setLogWriter($this->log);
    }

    protected function tearDown(): void
    {
        Logging::reset();

        parent::tearDown();
    }

    public static function environmentProvider(): Generator
    {
        $guzzle = 'guzzlehttp/guzzle';
        $instrumentation = 'open-telemetry/opentelemetry-auto-guzzle';

        yield 'all is well' => [['protobuf'], [$guzzle, $instrumentation], []];
        yield 'no protobuf' => [[], [$guzzle, $instrumentation], [self::PROTOBUF]];
        yield 'Guzzle without its instrumentation' => [['protobuf'], [$guzzle], [self::GUZZLE]];
        yield 'no Guzzle' => [['protobuf'], [], []];
        yield 'both' => [[], [$guzzle], [self::PROTOBUF, self::GUZZLE]];
    }

    /**
     * @param list<string> $extensions
     * @param list<string> $packages
     * @param list<string> $expected
     */
    #[DataProvider('environmentProvider')]
    public function testWarnsOnceAboutEachProblem(array $extensions, array $packages, array $expected): void
    {
        $pass = new BuildWarningsPass(
            static fn(string $extension): bool => in_array($extension, $extensions, true),
            static fn(string $package): bool => in_array($package, $packages, true),
        );

        $pass->process(new ContainerBuilder());

        self::assertSame($expected, array_column($this->log->records, 'message'));
        self::assertSame(
            array_fill(0, count($expected), 'warning'),
            array_column($this->log->records, 'level'),
        );
    }

    public function testRunsWhenTheContainerIsBuilt(): void
    {
        $workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-warnings-', true);
        (new Filesystem())->mkdir($workDir);
        $kernel = new TestKernel(['app_name' => 'my-app'], $workDir);

        try {
            $kernel->boot();

            // the library itself has Guzzle and its instrumentation installed
            self::assertSame(
                extension_loaded('protobuf') ? [] : [self::PROTOBUF],
                array_column($this->log->records, 'message'),
            );
        } finally {
            $kernel->shutdown();
            (new Filesystem())->remove($workDir);
        }
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use Generator;
use Http\Discovery\ClassDiscovery;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\BuildWarningsPass;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Import;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Job as MarkedService;
use Keboola\OpenTelemetryBundle\Tests\Unit\TestKernel;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\SDK\Common\Http\Psr\Client\Discovery;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionProperty;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\Filesystem\Filesystem;

class BuildWarningsPassTest extends TestCase
{
    private const PROTOBUF = 'The PHP extension protobuf is not loaded, the export of spans costs much more CPU';
    private const GUZZLE = 'guzzlehttp/guzzle is installed without open-telemetry/opentelemetry-auto-guzzle: '
        . 'Guzzle calls get no span and send no trace headers';
    private const NO_FACTORIES = 'No PSR-17 HTTP factories are installed, such as nyholm/psr7 or guzzlehttp/psr7: '
        . 'the otlp span export cannot start';
    private const NO_CLIENT = 'No PSR-18 HTTP client is installed, such as guzzlehttp/guzzle or symfony/http-client: '
        . 'the otlp span export cannot start';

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

    public static function attributeUseProvider(): Generator
    {
        yield 'a marked method' => [MarkedService::class, true];
        yield 'a method marked on an interface' => [Import::class, true];
        yield 'no marked method' => [ServiceConsumer::class, false];
        yield 'a class from a parameter' => ['%marked_class%', true];
        yield 'a class that does not exist' => ['App\Missing', false];
    }

    #[DataProvider('attributeUseProvider')]
    public function testWarnsWhenAServiceUsesWithSpanAndPhpIniTurnsItOff(string $class, bool $warns): void
    {
        $container = new ContainerBuilder();
        $container->setParameter('marked_class', MarkedService::class);
        $container->register('first', $class);
        $container->register('second', $class);

        $this->pass(turnedOff: true)->process($container);

        $messages = array_column($this->log->records, 'message');
        self::assertCount($warns ? 1 : 0, $messages);
        if ($warns) {
            self::assertIsString($messages[0]);
            self::assertStringStartsWith(
                'php.ini turns opentelemetry.attr_hooks_enabled off: #[WithSpan] makes no spans, for example on ',
                $messages[0],
            );
        }
    }

    public function testDoesNotWarnAboutWithSpanWhenItIsOn(): void
    {
        $container = new ContainerBuilder();
        $container->register('marked', MarkedService::class);

        $this->pass(turnedOff: false)->process($container);

        self::assertSame([], $this->log->records);
    }

    public function testIgnoresAbstractAndClasslessDefinitions(): void
    {
        $container = new ContainerBuilder();
        $container->register('abstract', MarkedService::class)->setAbstract(true);
        $container->register('synthetic')->setSynthetic(true);

        $this->pass(turnedOff: true)->process($container);

        self::assertSame([], $this->log->records);
    }

    public static function httpProvider(): Generator
    {
        yield 'a client and factories' => [true, true, []];
        yield 'no factories' => [false, true, [self::NO_FACTORIES]];
        yield 'no client' => [true, false, [self::NO_CLIENT]];
        yield 'neither' => [false, false, [self::NO_FACTORIES, self::NO_CLIENT]];
    }

    /**
     * @param list<string> $expected
     */
    #[DataProvider('httpProvider')]
    public function testWarnsWhenTheExportHasNoHttpClientOrFactories(
        bool $hasFactories,
        bool $hasClient,
        array $expected,
    ): void {
        $pass = new BuildWarningsPass(
            static fn(): bool => true,
            static fn(): bool => false,
            static fn(): bool => false,
            static fn(): bool => $hasFactories,
            static fn(): bool => $hasClient,
        );

        $pass->process(new ContainerBuilder());

        self::assertSame($expected, array_column($this->log->records, 'message'));
    }

    public function testWarnsWhenDiscoveryFindsNothing(): void
    {
        $strategies = new ReflectionProperty(ClassDiscovery::class, 'strategies');
        $installed = $strategies->getValue();

        try {
            $strategies->setValue(null, []);
            ClassDiscovery::clearCache();
            Discovery::setDiscoverers([]);

            (new BuildWarningsPass(static fn(): bool => true, static fn(): bool => false))
                ->process(new ContainerBuilder());
        } finally {
            $strategies->setValue(null, $installed);
            ClassDiscovery::clearCache();
            Discovery::reset();
        }

        self::assertSame([self::NO_FACTORIES, self::NO_CLIENT], array_column($this->log->records, 'message'));
    }

    public function testFindsTheHttpClientAndFactoriesOfTheLibrary(): void
    {
        (new BuildWarningsPass(static fn(): bool => true, static fn(): bool => false))
            ->process(new ContainerBuilder());

        self::assertSame([], $this->log->records);
    }

    private function pass(bool $turnedOff): BuildWarningsPass
    {
        return new BuildWarningsPass(
            static fn(): bool => true,
            static fn(): bool => false,
            static fn(): bool => $turnedOff,
            static fn(): bool => true,
            static fn(): bool => true,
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

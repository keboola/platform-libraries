<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use Generator;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\BuildWarningsPass;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Import;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Job as MarkedService;
use Keboola\OpenTelemetryBundle\Tests\Unit\TestKernel;
use OpenTelemetry\API\Behavior\Internal\Logging;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\Filesystem\Filesystem;

class BuildWarningsPassTest extends TestCase
{
    private const PROTOBUF = 'The PHP extension protobuf is not loaded, the export of spans costs much more CPU';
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

    public static function extensionProvider(): Generator
    {
        yield 'protobuf loaded' => [['protobuf'], []];
        yield 'no protobuf' => [[], [self::PROTOBUF]];
    }

    /**
     * @param list<string> $extensions
     * @param list<string> $expected
     */
    #[DataProvider('extensionProvider')]
    public function testWarnsWhenProtobufIsMissing(array $extensions, array $expected): void
    {
        $pass = new BuildWarningsPass(
            static fn(string $extension): bool => in_array($extension, $extensions, true),
            static fn(): bool => false,
        );

        $pass->process(new ContainerBuilder());

        self::assertSame($expected, array_column($this->log->records, 'message'));
        self::assertSame(
            array_fill(0, count($expected), 'warning'),
            array_column($this->log->records, 'level'),
        );
    }

    public function testTheSettingTurnsOffTheWarningAboutProtobufOnly(): void
    {
        $container = new ContainerBuilder();
        $container->setParameter('keboola_open_telemetry.build_warnings.missing_protobuf', false);
        $container->register('marked', MarkedService::class);
        $pass = new BuildWarningsPass(static fn(): bool => false, static fn(): bool => true);

        $pass->process($container);

        $messages = array_column($this->log->records, 'message');
        self::assertCount(1, $messages);
        self::assertIsString($messages[0]);
        self::assertStringStartsWith('php.ini turns opentelemetry.attr_hooks_enabled off', $messages[0]);
    }

    public function testWarnsAboutProtobufWhenTheSettingIsOn(): void
    {
        $container = new ContainerBuilder();
        $container->setParameter('keboola_open_telemetry.build_warnings.missing_protobuf', true);

        (new BuildWarningsPass(static fn(): bool => false, static fn(): bool => false))->process($container);

        self::assertSame([self::PROTOBUF], array_column($this->log->records, 'message'));
    }

    public static function settingProvider(): Generator
    {
        yield 'default' => [[], true];
        yield 'on' => [['build_warnings' => ['missing_protobuf' => true]], true];
        yield 'off' => [['build_warnings' => ['missing_protobuf' => false]], false];
    }

    /**
     * Whatever extensions the job has loaded, the pass gets the value of the setting from the container.
     *
     * @param array<string, mixed> $config
     */
    #[DataProvider('settingProvider')]
    public function testTheContainerHoldsTheValueOfTheSettingForThePass(array $config, bool $expected): void
    {
        $workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-warnings-', true);
        (new Filesystem())->mkdir($workDir);
        $kernel = new TestKernel(['app_name' => 'my-app'] + $config, $workDir);

        try {
            $kernel->boot();

            self::assertSame(
                $expected,
                $kernel->getContainer()->getParameter('keboola_open_telemetry.build_warnings.missing_protobuf'),
            );
        } finally {
            $kernel->shutdown();
            (new Filesystem())->remove($workDir);
        }
    }

    public function testNoWarningAboutProtobufWhenTheContainerIsBuiltWithTheSettingOff(): void
    {
        $workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-warnings-', true);
        (new Filesystem())->mkdir($workDir);
        $config = ['app_name' => 'my-app', 'build_warnings' => ['missing_protobuf' => false]];
        $kernel = new TestKernel($config, $workDir);

        try {
            $kernel->boot();

            self::assertSame([], array_column($this->log->records, 'message'));
        } finally {
            $kernel->shutdown();
            (new Filesystem())->remove($workDir);
        }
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

    private function pass(bool $turnedOff): BuildWarningsPass
    {
        return new BuildWarningsPass(
            static fn(): bool => true,
            static fn(): bool => $turnedOff,
        );
    }

    public function testRunsWhenTheContainerIsBuilt(): void
    {
        $workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-warnings-', true);
        (new Filesystem())->mkdir($workDir);
        $kernel = new TestKernel(['app_name' => 'my-app'], $workDir);

        try {
            $kernel->boot();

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

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Closure;
use Generator;
use Keboola\OpenTelemetryBundle\Log\TraceContextFormatter;
use Monolog\Formatter\FormatterInterface;
use Monolog\Formatter\JsonFormatter;
use Monolog\Formatter\LineFormatter;
use Monolog\Handler\FormattableHandlerInterface;
use Monolog\Handler\TestHandler;
use Monolog\Logger;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use stdClass;
use Symfony\Component\DependencyInjection\ChildDefinition;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\Filesystem\Filesystem;

class JsonFormatterDecorationTest extends TestCase
{
    use ActiveSpan;

    private string $workDir;
    /** @var list<FormatterTestKernel> */
    private array $kernels = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-formatter-', true);
        (new Filesystem())->mkdir($this->workDir);
    }

    protected function tearDown(): void
    {
        foreach ($this->kernels as $kernel) {
            $kernel->shutdown();
        }
        (new Filesystem())->remove($this->workDir);

        parent::tearDown();
    }

    public static function jsonFormatterProvider(): Generator
    {
        yield 'monolog.formatter.json' => [
            static fn(): string => 'monolog.formatter.json',
        ];
        yield 'positional arguments' => [
            static function (ContainerBuilder $container): string {
                $container->register('app.formatter', JsonFormatter::class)
                    ->setArguments([JsonFormatter::BATCH_MODE_NEWLINES, true, false, true]);

                return 'app.formatter';
            },
        ];
        yield 'one named argument' => [
            static function (ContainerBuilder $container): string {
                $container->register('app.formatter', JsonFormatter::class)
                    ->setArgument('$includeStacktraces', true);

                return 'app.formatter';
            },
        ];
        yield 'method call' => [
            static function (ContainerBuilder $container): string {
                $container->register('app.formatter', JsonFormatter::class)
                    ->addMethodCall('includeStacktraces', [true]);

                return 'app.formatter';
            },
        ];
        yield 'child definition' => [
            static function (ContainerBuilder $container): string {
                $container->setDefinition('app.formatter', new ChildDefinition('monolog.formatter.json'));

                return 'app.formatter';
            },
        ];
        yield 'alias' => [
            static function (ContainerBuilder $container): string {
                $container->setAlias('app.formatter', 'monolog.formatter.json');

                return 'app.formatter';
            },
        ];
    }

    /**
     * @param Closure(ContainerBuilder): string $registerFormatter
     */
    #[DataProvider('jsonFormatterProvider')]
    public function testDecoratedFormatterOnlyMovesTheIds(Closure $registerFormatter): void
    {
        // one call site for both, so the stack traces are equal
        [$original, $decorated] = array_map(
            fn(bool $enabled): stdClass => $this->logLine(
                $registerFormatter,
                ['logs' => ['decorate_json_formatter' => $enabled]],
            ),
            [false, true],
        );

        self::assertSame(self::TRACE_ID, $decorated->trace_id ?? null);
        self::assertSame(self::SPAN_ID, $decorated->span_id ?? null);

        self::assertInstanceOf(stdClass::class, $original->extra);
        self::assertSame(self::TRACE_ID, $original->extra->trace_id ?? null);
        unset($original->extra->trace_id, $original->extra->span_id, $original->datetime);
        unset($decorated->trace_id, $decorated->span_id, $decorated->datetime);
        self::assertSame(json_encode($original), json_encode($decorated));
    }

    public function testFormatterWithStackTraceStringsKeepsThem(): void
    {
        $line = $this->logLine(static function (ContainerBuilder $container): string {
            $container->register('app.formatter', StringTraceJsonFormatter::class);

            return 'app.formatter';
        });

        self::assertSame(self::TRACE_ID, $line->trace_id ?? null);
        self::assertInstanceOf(stdClass::class, $line->context);
        self::assertInstanceOf(stdClass::class, $line->context->exception);
        self::assertIsString($line->context->exception->trace);
    }

    public function testSubclassOfTheJsonFormatterIsDecorated(): void
    {
        $line = $this->logLine(static function (ContainerBuilder $container): string {
            $container->register('app.formatter', CustomJsonFormatter::class);

            return 'app.formatter';
        });

        self::assertSame(self::TRACE_ID, $line->trace_id ?? null);
        self::assertSame(self::SPAN_ID, $line->span_id ?? null);
        self::assertInstanceOf(stdClass::class, $line->extra);
        self::assertObjectNotHasProperty('trace_id', $line->extra);
    }

    public function testFormatterBuiltByAFactoryIsDecorated(): void
    {
        $registerFormatter = static function (ContainerBuilder $container): string {
            $container->register('app.formatter', JsonFormatter::class)
                ->setFactory([CustomJsonFormatter::class, 'create'])
                ->setPublic(true);

            return 'app.formatter';
        };
        $kernel = $this->bootKernel($registerFormatter);

        $formatter = $this->getHandlerFormatter($kernel);

        self::assertInstanceOf(TraceContextFormatter::class, $formatter);
        self::assertSame($kernel->getContainer()->get('app.formatter')::class, CustomJsonFormatter::class);
        self::assertSame(self::TRACE_ID, $this->logLine($registerFormatter)->trace_id ?? null);
    }

    public function testSetFormatterCallOfOwnHandlerServiceIsDecorated(): void
    {
        $kernel = $this->bootKernel(static function (ContainerBuilder $container): ?string {
            $container->register('app.handler', TestHandler::class)
                ->addMethodCall('setFormatter', [new Reference('monolog.formatter.json')])
                ->setPublic(true);

            return null;
        });

        $handler = $kernel->getContainer()->get('app.handler');

        self::assertInstanceOf(FormattableHandlerInterface::class, $handler);
        self::assertInstanceOf(TraceContextFormatter::class, $handler->getFormatter());
    }

    public function testTheServiceOfTheFormatterStaysTheJsonFormatter(): void
    {
        $kernel = $this->bootKernel(static fn(): string => 'monolog.formatter.json');

        self::assertSame(JsonFormatter::class, $kernel->getContainer()->get('monolog.formatter.json')::class);
    }

    public static function untouchedFormatterProvider(): Generator
    {
        yield 'other formatter' => [
            static fn(): string => 'monolog.formatter.line',
            LineFormatter::class,
        ];
        yield 'no formatter' => [
            static fn(): ?string => null,
            LineFormatter::class,
        ];
        yield 'formatter that already writes the ids' => [
            static function (ContainerBuilder $container): string {
                $container->register('app.formatter', TraceContextFormatter::class)
                    ->setArguments([new Reference('monolog.formatter.json')]);

                return 'app.formatter';
            },
            TraceContextFormatter::class,
        ];
    }

    /**
     * @param Closure(ContainerBuilder): ?string $registerFormatter
     * @param class-string $expectedClass
     */
    #[DataProvider('untouchedFormatterProvider')]
    public function testOtherFormatterIsLeftAlone(Closure $registerFormatter, string $expectedClass): void
    {
        $kernel = $this->bootKernel($registerFormatter);

        self::assertSame($expectedClass, $this->getHandlerFormatter($kernel)::class);
    }

    public function testFormatterThatAlreadyWritesTheIdsWritesThemOnce(): void
    {
        $line = $this->logLine(static function (ContainerBuilder $container): string {
            $container->register('app.formatter', TraceContextFormatter::class)
                ->setArguments([new Reference('monolog.formatter.json')]);

            return 'app.formatter';
        });

        self::assertSame(self::TRACE_ID, $line->trace_id ?? null);
        self::assertInstanceOf(stdClass::class, $line->extra);
        self::assertObjectNotHasProperty('trace_id', $line->extra);
    }

    public function testDecorationCanBeTurnedOff(): void
    {
        $kernel = $this->bootKernel(
            static fn(): string => 'monolog.formatter.json',
            ['logs' => ['decorate_json_formatter' => false]],
        );

        self::assertSame(JsonFormatter::class, $this->getHandlerFormatter($kernel)::class);
    }

    private function getHandlerFormatter(FormatterTestKernel $kernel): FormatterInterface
    {
        $handler = $kernel->getContainer()->get('monolog.handler.main');
        self::assertInstanceOf(FormattableHandlerInterface::class, $handler);

        return $handler->getFormatter();
    }

    /**
     * @param Closure(ContainerBuilder): ?string $registerFormatter
     * @param array<string, mixed> $bundleConfig
     */
    private function logLine(Closure $registerFormatter, array $bundleConfig = []): stdClass
    {
        $kernel = $this->bootKernel($registerFormatter, $bundleConfig);
        $logger = $kernel->getContainer()->get('monolog.logger');
        self::assertInstanceOf(Logger::class, $logger);

        $exception = new RuntimeException('Failure', 0, new RuntimeException('Cause'));
        $this->inSpan(fn() => $logger->info('Hello', ['exception' => $exception]));
        $logger->close();

        // decoded as an object, so that "{}" and "[]" differ
        $line = json_decode((string) file_get_contents($kernel->getOutputPath()), flags: JSON_THROW_ON_ERROR);
        self::assertInstanceOf(stdClass::class, $line);

        return $line;
    }

    /**
     * @param Closure(ContainerBuilder): ?string $registerFormatter
     * @param array<string, mixed> $bundleConfig
     */
    private function bootKernel(Closure $registerFormatter, array $bundleConfig = []): FormatterTestKernel
    {
        $kernel = new FormatterTestKernel(
            ['app_name' => 'my-app'] + $bundleConfig,
            $this->workDir . '/' . count($this->kernels),
            $registerFormatter,
        );
        $kernel->boot();
        $this->kernels[] = $kernel;

        return $kernel;
    }
}

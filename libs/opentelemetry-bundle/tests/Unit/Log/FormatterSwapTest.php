<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Closure;
use Generator;
use Keboola\OpenTelemetryBundle\Log\TraceContextJsonFormatter;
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

class FormatterSwapTest extends TestCase
{
    use ActiveSpan;

    private const ERROR_CONTROL_FORMATTER = 'Keboola\ErrorControl\Monolog\Formatter\JsonFormatter';

    private string $workDir;
    /** @var list<FormatterSwapTestKernel> */
    private array $kernels = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-swap-', true);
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
    public function testSwappedFormatterOnlyMovesTheIds(Closure $registerFormatter): void
    {
        // one call site for both, so the stack traces are equal
        [$original, $swapped] = array_map(
            fn(bool $enabled): stdClass => $this->logLine(
                $registerFormatter,
                ['logs' => ['swap_json_formatter' => $enabled]],
            ),
            [false, true],
        );

        self::assertSame(self::TRACE_ID, $swapped->trace_id ?? null);
        self::assertSame(self::SPAN_ID, $swapped->span_id ?? null);

        self::assertInstanceOf(stdClass::class, $original->extra);
        self::assertSame(self::TRACE_ID, $original->extra->trace_id ?? null);
        unset($original->extra->trace_id, $original->extra->span_id, $original->datetime);
        unset($swapped->trace_id, $swapped->span_id, $swapped->datetime);
        self::assertSame(json_encode($original), json_encode($swapped));
    }

    public function testErrorControlFormatterIsSwappedWithStackTraceStrings(): void
    {
        // the class is not installed, so only a swapped container can create the handler
        $line = $this->logLine(static function (ContainerBuilder $container): string {
            $container->register('app.formatter', self::ERROR_CONTROL_FORMATTER);

            return 'app.formatter';
        });

        self::assertSame(self::TRACE_ID, $line->trace_id ?? null);
        self::assertInstanceOf(stdClass::class, $line->context);
        self::assertInstanceOf(stdClass::class, $line->context->exception);
        self::assertIsString($line->context->exception->trace);
    }

    public function testSetFormatterCallOfOwnHandlerServiceIsSwapped(): void
    {
        $kernel = $this->bootKernel(static function (ContainerBuilder $container): ?string {
            $container->register('app.handler', TestHandler::class)
                ->addMethodCall('setFormatter', [new Reference('monolog.formatter.json')])
                ->setPublic(true);

            return null;
        });

        $handler = $kernel->getContainer()->get('app.handler');

        self::assertInstanceOf(FormattableHandlerInterface::class, $handler);
        self::assertNotSame(JsonFormatter::class, $handler->getFormatter()::class);
        self::assertInstanceOf(JsonFormatter::class, $handler->getFormatter());
    }

    public static function untouchedFormatterProvider(): Generator
    {
        yield 'subclass of the JSON formatter' => [
            static function (ContainerBuilder $container): string {
                $container->register('app.formatter', CustomJsonFormatter::class);

                return 'app.formatter';
            },
            CustomJsonFormatter::class,
        ];
        yield 'other formatter' => [
            static fn(): string => 'monolog.formatter.line',
            LineFormatter::class,
        ];
        yield 'no formatter' => [
            static fn(): ?string => null,
            LineFormatter::class,
        ];
        yield 'formatter of the bundle' => [
            static fn(): string => 'keboola_open_telemetry.log_formatter',
            TraceContextJsonFormatter::class,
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

        self::assertSame($expectedClass, $this->getHandlerFormatterClass($kernel));
    }

    public function testHandlerKeepsTheFormatterBuiltByAFactory(): void
    {
        $kernel = $this->bootKernel(static function (ContainerBuilder $container): string {
            $container->register('app.formatter', JsonFormatter::class)
                ->setFactory([CustomJsonFormatter::class, 'create'])
                ->setPublic(true);

            return 'app.formatter';
        });

        $handler = $kernel->getContainer()->get('monolog.handler.main');

        self::assertInstanceOf(FormattableHandlerInterface::class, $handler);
        self::assertSame($kernel->getContainer()->get('app.formatter'), $handler->getFormatter());
    }

    public function testSwapCanBeTurnedOff(): void
    {
        $kernel = $this->bootKernel(
            static fn(): string => 'monolog.formatter.json',
            ['logs' => ['swap_json_formatter' => false]],
        );

        self::assertSame(JsonFormatter::class, $this->getHandlerFormatterClass($kernel));
    }

    private function getHandlerFormatterClass(FormatterSwapTestKernel $kernel): string
    {
        $handler = $kernel->getContainer()->get('monolog.handler.main');
        self::assertInstanceOf(FormattableHandlerInterface::class, $handler);

        return $handler->getFormatter()::class;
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
    private function bootKernel(Closure $registerFormatter, array $bundleConfig = []): FormatterSwapTestKernel
    {
        $kernel = new FormatterSwapTestKernel(
            ['app_name' => 'my-app'] + $bundleConfig,
            $this->workDir . '/' . count($this->kernels),
            $registerFormatter,
        );
        $kernel->boot();
        $this->kernels[] = $kernel;

        return $kernel;
    }
}

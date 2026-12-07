<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Console\ConsoleRunSpan;
use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use Keboola\OpenTelemetryBundle\Console\UntracedCommands;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedCommand;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\ServiceApplication;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;

/**
 * The run of an application, in the process of PHPUnit, with the hook on run() and the console tracer together: the
 * window of an untraced command is opened once and closed once (records 0043 and 0044).
 */
class ConsoleRunSpanPairingTest extends TestCase
{
    use SetsEnvironment;

    private SpanRecorder $recorder;
    private ScopeInterface $scope;

    protected function setUp(): void
    {
        parent::setUp();

        UntracedCommands::reset();
        DroppedTraces::reset();
        ConsoleRunSpan::reset();
        $this->recorder = new SpanRecorder();
        $this->scope = Configurator::create()->withTracerProvider($this->recorder->tracerProvider())->activate();
    }

    protected function tearDown(): void
    {
        $this->scope->detach();
        UntracedCommands::reset();
        DroppedTraces::reset();
        ConsoleRunSpan::reset();

        parent::tearDown();
    }

    public function testOpensTheWindowOfAnUntracedCommandOnceAndClosesItWithTheCommand(): void
    {
        $during = [];
        $command = new MarkedCommand('app:daemon');
        $command->setCode(static function () use (&$during): int {
            $during[] = UntracedCommands::covers(PHP_INT_MAX);

            return 0;
        });

        $this->runApplication($command);

        self::assertSame([true], $during);
        self::assertFalse(UntracedCommands::covers(PHP_INT_MAX), 'the window is closed');
        self::assertSame(['lock acquire', 'lock release', 'console'], $this->droppedNames());
    }

    public function testOpensNoWindowForATracedCommand(): void
    {
        $during = [];
        $command = new Command('app:report');
        $command->setCode(static function () use (&$during): int {
            $during[] = UntracedCommands::covers(PHP_INT_MAX);

            return 0;
        });

        $this->runApplication($command);

        self::assertSame([false], $during);
        self::assertFalse(UntracedCommands::covers(PHP_INT_MAX));
        self::assertSame([], $this->droppedNames());
        self::assertEqualsCanonicalizing(
            ['lock acquire', 'lock release', 'app:report'],
            array_map(static fn(ImmutableSpan $span) => $span->getName(), $this->recorder->exportedSpans()),
        );
    }

    public function testClosesTheWindowWhenAnUntracedCommandRunsAfterAnother(): void
    {
        $this->runApplication(new MarkedCommand('app:daemon'));
        $this->runApplication(new MarkedCommand('app:daemon'));

        self::assertFalse(UntracedCommands::covers(PHP_INT_MAX));
        self::assertCount(2, array_keys($this->droppedNames(), 'console', true));
    }

    /**
     * @return list<string> the names of the recorded spans whose trace the exporter drops
     */
    private function droppedNames(): array
    {
        return array_values(array_map(
            static fn(ImmutableSpan $span) => $span->getName(),
            array_filter(
                $this->recorder->finishedSpans(),
                static fn(ImmutableSpan $span) => DroppedTraces::has($span->getTraceId()),
            ),
        ));
    }

    public function testOpensTheWindowOfABareApplicationOnceAndClosesItWithTheCommand(): void
    {
        $during = [];
        $command = new Command('app:report');
        $command->setCode(static function () use (&$during): int {
            $during[] = UntracedCommands::covers(PHP_INT_MAX);

            return 0;
        });

        $this->runApplication($command, isBare: true);

        self::assertSame([true], $during);
        self::assertFalse(UntracedCommands::covers(PHP_INT_MAX), 'the window is closed');
        self::assertSame(['lock acquire', 'lock release', 'console'], $this->droppedNames());
    }

    public function testOpensNoWindowForABareApplicationWhenTheSwitchIsOn(): void
    {
        $this->setEnvironment('KBC_OTEL_TRACE_CLI', 'on');
        $during = [];
        $command = new Command('app:report');
        $command->setCode(static function () use (&$during): int {
            $during[] = UntracedCommands::covers(PHP_INT_MAX);

            return 0;
        });

        $this->runApplication($command, isBare: true);

        self::assertSame([false], $during);
        self::assertSame([], $this->droppedNames());
        self::assertEqualsCanonicalizing(
            ['lock acquire', 'lock release', 'app:report'],
            array_map(static fn(ImmutableSpan $span) => $span->getName(), $this->recorder->exportedSpans()),
        );
    }

    public function testClosesTheWindowOfABareApplicationWhoseCommandThrows(): void
    {
        $command = new Command('app:report');
        $command->setCode(static fn(): int => throw new RuntimeException('failed'));

        $this->runApplication($command, isBare: true);

        self::assertFalse(UntracedCommands::covers(PHP_INT_MAX), 'the window is closed');
    }

    private function runApplication(Command $command, bool $isBare = false): void
    {
        $dispatcher = new EventDispatcher();
        if (!$isBare) {
            $dispatcher->addSubscriber(new ConsoleTracer($this->recorder->tracerProvider()));
        }
        $application = new ServiceApplication();
        $application->setDispatcher($dispatcher);
        $application->setAutoExit(false);
        $application->setSignalsToDispatchEvent();
        $application->addCommands([$command]);

        $application->run(new ArrayInput(['command' => (string) $command->getName()]), new NullOutput());
    }
}

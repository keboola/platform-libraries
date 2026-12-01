<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Closure;
use Generator;
use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanContext;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Common\Configuration\Resolver\CompositeResolver;
use OpenTelemetry\SDK\Common\Configuration\Resolver\ResolverInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\Console\Event\ConsoleCommandEvent;
use Symfony\Component\Console\Event\ConsoleErrorEvent;
use Symfony\Component\Console\Event\ConsoleTerminateEvent;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;

class ConsoleTracerTest extends TestCase
{
    use SetsEnvironment;

    private const SCOPE = 'keboola.opentelemetry_bundle.console';
    private const CONTRIB_CONSOLE_SCOPE = 'io.opentelemetry.contrib.php.symfony_console';
    private const SWITCH = 'KBC_OTEL_TRACE_CLI';

    private SpanRecorder $recorder;
    private EventDispatcher $dispatcher;
    private Application $application;

    protected function setUp(): void
    {
        parent::setUp();

        $this->recorder = new SpanRecorder();
        $this->dispatcher = new EventDispatcher();
        $this->dispatcher->addSubscriber(new ConsoleTracer($this->recorder->tracerProvider()));
        $this->application = new Application();
        $this->application->setDispatcher($this->dispatcher);
        $this->application->setAutoExit(false);
        // signals are tested in their own processes: here the handlers would stay in the process of PHPUnit
        $this->application->setSignalsToDispatchEvent();
    }

    protected function tearDown(): void
    {
        // every test has to leave the context as it found it
        self::assertNull(Context::storage()->scope());

        parent::tearDown();
    }

    public function testTracesACommandAsAServerRootSpan(): void
    {
        $this->addCommand('app:report', function (): int {
            $this->recorder->span('query')->startSpan()->end();

            return 0;
        });

        self::assertSame(0, $this->runCommand('app:report'));

        [$query, $root] = $this->recorder->finishedSpans();
        self::assertSame('app:report', $root->getName());
        self::assertSame(SpanKind::KIND_SERVER, $root->getKind());
        self::assertSame(self::SCOPE, $root->getInstrumentationScope()->getName());
        self::assertFalse($root->getParentContext()->isValid());
        self::assertSame(['process.exit.code' => 0], $root->getAttributes()->toArray());
        self::assertSame(StatusCode::STATUS_UNSET, $root->getStatus()->getCode());
        self::assertSame($root->getSpanId(), $query->getParentSpanId());
    }

    public function testNamesTheSpanAfterTheCommandNotAfterItsAlias(): void
    {
        $this->addCommand('app:report', static fn(): int => 0)->setAliases(['report']);

        $this->runCommand('report');

        self::assertSame(['app:report'], $this->spanNames());
    }

    public function testFailsTheSpanOnAnExitCodeOtherThanZero(): void
    {
        $this->addCommand('app:report', static fn(): int => 3);

        self::assertSame(3, $this->runCommand('app:report'));

        $root = $this->onlySpan();
        self::assertSame(3, $root->getAttributes()->get('process.exit.code'));
        self::assertSame(StatusCode::STATUS_ERROR, $root->getStatus()->getCode());
        self::assertSame('Exit code 3', $root->getStatus()->getDescription());
    }

    public function testRecordsTheExceptionOfACommand(): void
    {
        $this->addCommand('app:report', static fn(): int => throw new RuntimeException('no such report'));

        self::assertSame(1, $this->runCommand('app:report'));

        $root = $this->onlySpan();
        self::assertSame(1, $root->getAttributes()->get('process.exit.code'));
        self::assertSame(StatusCode::STATUS_ERROR, $root->getStatus()->getCode());
        self::assertSame('no such report', $root->getStatus()->getDescription());
        self::assertSame(['exception'], array_map(static fn($event) => $event->getName(), $root->getEvents()));
        self::assertSame('no such report', $root->getEvents()[0]->getAttributes()->get('exception.message'));
    }

    public function testDoesNotFailTheSpanWhenAListenerTurnsTheErrorIntoSuccess(): void
    {
        $this->addCommand('app:report', static fn(): int => throw new RuntimeException('expected'));
        $this->dispatcher->addListener(
            ConsoleEvents::ERROR,
            static fn(ConsoleErrorEvent $event) => $event->setExitCode(0),
        );

        self::assertSame(0, $this->runCommand('app:report'));

        $root = $this->onlySpan();
        self::assertSame(StatusCode::STATUS_UNSET, $root->getStatus()->getCode());
        self::assertCount(1, $root->getEvents());
    }

    public function testFailsTheSpanOfACommandThatAListenerDisables(): void
    {
        $this->addCommand('app:report', static fn(): int => 0);
        $this->dispatcher->addListener(
            ConsoleEvents::COMMAND,
            static fn(ConsoleCommandEvent $event) => $event->disableCommand(),
        );

        $this->runCommand('app:report');

        self::assertSame(
            ConsoleCommandEvent::RETURN_CODE_DISABLED,
            $this->onlySpan()->getAttributes()->get('process.exit.code'),
        );
    }

    public function testStartsEachRunOfTheApplicationWithItsOwnRoot(): void
    {
        $this->addCommand('app:report', static fn(): int => 0);

        $this->runCommand('app:report');
        $this->runCommand('app:report');

        [$first, $second] = $this->recorder->finishedSpans();
        self::assertNotSame($first->getTraceId(), $second->getTraceId());
    }

    public static function regularCommandProvider(): Generator
    {
        yield 'consumer' => ['messenger:consume'];
        yield 'cache' => ['cache:clear'];
        yield 'assets' => ['assets:install'];
    }

    #[DataProvider('regularCommandProvider')]
    public function testTracesEveryCommandAlike(string $name): void
    {
        $this->addCommand($name, static fn(): int => 0);

        $this->runCommand($name);

        self::assertSame([$name], $this->spanNames());
    }

    public static function switchOffProvider(): Generator
    {
        foreach (['false', 'off', '0', 'no', 'False'] as $value) {
            yield $value => [$value];
        }
    }

    #[DataProvider('switchOffProvider')]
    public function testTracesNoRootWithTheSwitchOff(string $value): void
    {
        $this->setEnvironment(self::SWITCH, $value);
        $current = null;
        $this->addCommand('app:report', function () use (&$current): int {
            $current = Span::getCurrent()->getContext()->isValid();
            $this->recorder->span('query')->startSpan()->end();

            return 3;
        });

        self::assertSame(3, $this->runCommand('app:report'));

        self::assertSame(['query'], $this->spanNames());
        self::assertFalse($current);
    }

    public function testTracesTheCommandWhenTheSwitchCannotBeRead(): void
    {
        $resolver = new class () implements ResolverInterface {
            public bool $isBroken = true;

            public function hasVariable(string $variableName): bool
            {
                if ($this->isBroken && $variableName === 'KBC_OTEL_TRACE_CLI') {
                    throw new RuntimeException('the configuration cannot be read');
                }

                return false;
            }

            public function retrieveValue(string $variableName): mixed
            {
                return null;
            }
        };
        CompositeResolver::instance()->addResolver($resolver);
        $this->addCommand('app:report', static fn(): int => 0);

        try {
            self::assertSame(0, $this->runCommand('app:report'));
        } finally {
            // the resolvers of the SDK cannot be removed
            $resolver->isBroken = false;
        }

        self::assertSame(['app:report'], $this->spanNames());
    }

    public function testReadsTheSwitchWhenEachCommandStarts(): void
    {
        $this->addCommand('app:first', static fn(): int => 0);
        $this->addCommand('app:second', static fn(): int => 0);

        $this->setEnvironment(self::SWITCH, 'off');
        $this->runCommand('app:first');
        $this->setEnvironment(self::SWITCH, 'on');
        $this->runCommand('app:second');

        self::assertSame(['app:second'], $this->spanNames());
    }

    public function testTracesNoSecondRootForACommandRunByACommand(): void
    {
        $this->addCommand('app:inner', static fn(): int => 2);
        $this->addCommand('app:outer', function (): int {
            $this->runCommand('app:inner');

            return 0;
        });

        $this->runCommand('app:outer');

        $root = $this->onlySpan();
        self::assertSame('app:outer', $root->getName());
        self::assertSame(0, $root->getAttributes()->get('process.exit.code'));
        self::assertSame(StatusCode::STATUS_UNSET, $root->getStatus()->getCode());
    }

    public function testTracesNoRootForAWorkerOfRoadRunner(): void
    {
        // RoadRunner sets it for every worker it starts
        $this->setEnvironment('RR_MODE', 'http');
        $this->setEnvironment(self::SWITCH, 'on');
        $this->addCommand('app:rr-worker', function (): int {
            $this->recorder->span('request')->startSpan()->end();

            return 0;
        });

        $this->runCommand('app:rr-worker');

        self::assertSame(['request'], $this->spanNames());
    }

    public function testStartsNoRootUnderASpanOfAnotherProcess(): void
    {
        $this->addCommand('app:report', static fn(): int => 1);
        $scope = Span::wrap(SpanContext::createFromRemoteParent(
            '0af7651916cd43dd8448eb211c80319c',
            'b7ad6b7169203331',
        ))->activate();

        try {
            $this->runCommand('app:report');
        } finally {
            $scope->detach();
        }

        self::assertSame([], $this->spanNames());
    }

    public static function resultProvider(): Generator
    {
        yield 'success' => ['on', static fn(): int => 0, 0, StatusCode::STATUS_UNSET, ''];
        yield 'exit code' => ['on', static fn(): int => 4, 4, StatusCode::STATUS_ERROR, 'Exit code 4'];
        yield 'exception' => [
            'on',
            static fn(): int => throw new RuntimeException('broken'),
            1,
            StatusCode::STATUS_ERROR,
            'broken',
        ];
        yield 'switch off' => ['off', static fn(): int => 4, 4, StatusCode::STATUS_ERROR, 'Exit code 4'];
    }

    /**
     * @param Closure(): int $code
     */
    #[DataProvider('resultProvider')]
    public function testPutsTheResultOnTheProcessSpan(
        string $switch,
        Closure $code,
        int $exitCode,
        string $status,
        string $description,
    ): void {
        $this->setEnvironment(self::SWITCH, $switch);
        $this->addCommand('app:report', function () use ($code): int {
            $child = $this->recorder->span('step')->startSpan();
            $scope = $child->activate();
            try {
                return $code();
            } finally {
                $scope->detach();
                $child->end();
            }
        });

        $this->underSpan('process', 'test', fn() => $this->runCommand('app:report'));

        [$step, $process] = $this->recorder->finishedSpans();
        self::assertSame('process', $process->getName());
        self::assertSame($exitCode, $process->getAttributes()->get('process.exit.code'));
        self::assertSame($status, $process->getStatus()->getCode());
        self::assertSame($description, $process->getStatus()->getDescription());
        self::assertSame([], $step->getAttributes()->toArray());
        self::assertSame([], $process->getEvents());
    }

    public function testPutsTheResultOnTheRootOfTheProcessNotOnTheSpanInBetween(): void
    {
        $this->addCommand('app:report', static fn(): int => 4);

        $this->underSpan('process', 'test', fn() => $this->underSpan(
            'step',
            'test',
            fn() => $this->runCommand('app:report'),
        ));

        [$step, $process] = $this->recorder->finishedSpans();
        self::assertSame([], $step->getAttributes()->toArray());
        self::assertSame(4, $process->getAttributes()->get('process.exit.code'));
    }

    public function testPutsOnlyTheResultOfTheOutermostCommandOnTheProcessSpan(): void
    {
        $this->addCommand('app:inner', static fn(): int => 2);
        $this->addCommand('app:outer', function (): int {
            $this->runCommand('app:inner');

            return 0;
        });

        $this->underSpan('process', 'test', fn() => $this->runCommand('app:outer'));

        $process = $this->onlySpan();
        self::assertSame(0, $process->getAttributes()->get('process.exit.code'));
        self::assertSame(StatusCode::STATUS_UNSET, $process->getStatus()->getCode());
    }

    public function testTakesASignalAsTheNormalEndOfACommandWithTheSwitchOff(): void
    {
        $this->setEnvironment(self::SWITCH, 'off');
        $daemon = $this->addCommand('app:daemon', static fn(): int => 0);

        $this->underSpan('process', 'test', function () use ($daemon): void {
            $input = new ArrayInput([]);
            $output = new BufferedOutput();
            $this->dispatcher->dispatch(new ConsoleCommandEvent($daemon, $input, $output), ConsoleEvents::COMMAND);
            // what Symfony 8 sends when SIGTERM ends a command
            $this->dispatcher->dispatch(
                new ConsoleTerminateEvent($daemon, $input, $output, 143, 15),
                ConsoleEvents::TERMINATE,
            );
        });

        $process = $this->onlySpan();
        self::assertSame(143, $process->getAttributes()->get('process.exit.code'));
        self::assertSame(StatusCode::STATUS_UNSET, $process->getStatus()->getCode());
    }

    public static function contribSpanProvider(): Generator
    {
        yield 'console instrumentation of contrib' => [self::CONTRIB_CONSOLE_SCOPE, SpanKind::KIND_INTERNAL];
        yield 'server span of contrib' => ['io.opentelemetry.contrib.php.symfony', SpanKind::KIND_SERVER];
    }

    /**
     * @param non-empty-string $scope
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('contribSpanProvider')]
    public function testLeavesASpanOfContribAsItIs(string $scope, int $kind): void
    {
        $this->addCommand('app:report', static fn(): int => 1);

        $this->underSpan('app:rep', $scope, fn() => $this->runCommand('app:report'), $kind);

        $span = $this->onlySpan();
        self::assertSame('app:rep', $span->getName());
        self::assertSame($kind, $span->getKind());
        self::assertSame([], $span->getAttributes()->toArray());
        self::assertSame(StatusCode::STATUS_UNSET, $span->getStatus()->getCode());
    }

    public function testKeepsTheUnitsOfADaemonOutOfTheConsoleSpanOfContrib(): void
    {
        $this->setEnvironment(self::SWITCH, 'off');
        $this->addCommand('app:daemon', function (): int {
            $this->recorder->span('first unit')->startSpan()->end();
            $this->recorder->span('second unit')->startSpan()->end();

            return 0;
        });

        $current = null;
        $key = Context::createKey('app');
        $scope = Context::storage()->attach(Context::getCurrent()->with($key, 'value'));
        $this->addCommand('app:context', static function () use ($key, &$kept): int {
            $kept = Context::getCurrent()->get($key);

            return 0;
        });
        $contrib = $this->underSpan(
            'app:daemon',
            self::CONTRIB_CONSOLE_SCOPE,
            function () use (&$current): void {
                $before = Span::getCurrent();
                $this->runCommand('app:daemon');
                $this->runCommand('app:context');
                // contrib ends the span on the top of the stack, which has to be its own again
                $current = Span::getCurrent() === $before;
            },
        );
        $scope->detach();

        self::assertTrue($current);
        // only the span goes: the rest of the context stays
        self::assertSame('value', $kept);
        [$first, $second, $console] = $this->recorder->finishedSpans();
        self::assertSame($contrib, $console->getSpanId());
        self::assertFalse($first->getParentContext()->isValid());
        self::assertFalse($second->getParentContext()->isValid());
        self::assertNotSame($first->getTraceId(), $second->getTraceId());
        self::assertSame([], $console->getAttributes()->toArray());
    }

    public function testKeepsTheSpanOfAnotherConsoleInstrumentationAsAChild(): void
    {
        $this->addCommand('app:report', function (): int {
            $this->recorder->span('app:report', self::CONTRIB_CONSOLE_SCOPE)->startSpan()->end();

            return 0;
        });

        $this->runCommand('app:report');

        [$contrib, $root] = $this->recorder->finishedSpans();
        self::assertSame(self::SCOPE, $root->getInstrumentationScope()->getName());
        self::assertSame($root->getSpanId(), $contrib->getParentSpanId());
    }

    public function testIgnoresTheEndOfACommandItDidNotSeeStart(): void
    {
        $this->addCommand('app:report', static fn(): int => 0);
        $this->dispatcher->addListener(
            ConsoleEvents::COMMAND,
            static fn() => throw new RuntimeException('before the tracer'),
            2048,
        );

        self::assertSame(1, $this->runCommand('app:report'));

        self::assertSame([], $this->spanNames());
    }

    public function testEndsTheRootWhenACommandInsideDidNotEnd(): void
    {
        $this->addCommand('app:inner', static fn(): int => 0);
        $this->addCommand('app:outer', function (): int {
            try {
                $this->runCommand('app:inner', catchExceptions: false);
            } catch (RuntimeException) {
            }

            return 0;
        });
        $this->dispatcher->addListener(
            ConsoleEvents::TERMINATE,
            static function (ConsoleTerminateEvent $event): void {
                if ($event->getCommand()?->getName() === 'app:inner') {
                    throw new RuntimeException('the tracer does not see the end');
                }
            },
        );

        $this->runCommand('app:outer');
        $this->runCommand('app:outer');

        self::assertSame(['app:outer', 'app:outer'], $this->spanNames());
    }

    /**
     * @param Closure(): int $code
     */
    private function addCommand(string $name, Closure $code): Command
    {
        $command = new Command($name);
        $command->setCode(static fn(): int => $code());
        // add() is deprecated in Symfony 7.4, addCommand() does not exist before it
        $this->application->addCommands([$command]);

        return $command;
    }

    private function runCommand(string $name, bool $catchExceptions = true): int
    {
        $this->application->setCatchExceptions($catchExceptions);

        return $this->application->run(new ArrayInput(['command' => $name]), new BufferedOutput());
    }

    /**
     * @param non-empty-string $name
     * @param non-empty-string $scope
     * @param SpanKind::KIND_* $kind
     * @return string the id of the span
     */
    private function underSpan(
        string $name,
        string $scope,
        Closure $work,
        int $kind = SpanKind::KIND_INTERNAL,
    ): string {
        $span = $this->recorder->span($name, $scope)->setSpanKind($kind)->startSpan();
        $active = $span->activate();
        try {
            $work();
        } finally {
            $active->detach();
            $span->end();
        }

        return $span->getContext()->getSpanId();
    }

    /**
     * @return list<string>
     */
    private function spanNames(): array
    {
        return array_map(static fn(ImmutableSpan $span) => $span->getName(), $this->recorder->finishedSpans());
    }

    private function onlySpan(): ImmutableSpan
    {
        $spans = $this->recorder->finishedSpans();
        self::assertCount(1, $spans);

        return $spans[0];
    }
}

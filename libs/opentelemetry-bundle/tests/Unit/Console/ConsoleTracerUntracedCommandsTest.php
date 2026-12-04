<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Generator;
use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\ChildOfMarkedCommand;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\ChildOfMarkedMethodCommands;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\ImplementsMarkedInterfaceCommand;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedCommand;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedInvokable;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedInvokeMethod;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedMethodCommands;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedStaticMethod;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MethodCommands;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\UnmarkedService;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\SDK\Common\Configuration\Resolver\CompositeResolver;
use OpenTelemetry\SDK\Common\Configuration\Resolver\ResolverInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Command\TraceableCommand;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\Stopwatch\Stopwatch;

class ConsoleTracerUntracedCommandsTest extends TestCase
{
    use SetsEnvironment;

    private const SWITCH = 'KBC_OTEL_TRACE_CLI';
    private const COMMANDS = ['app:report', 'messenger:consume', 'cache:clear', 'cache:warmup', 'assets:install'];

    public static function listProvider(): Generator
    {
        $patterns = ['messenger:consume', 'cache:*', 'assets:*'];
        yield 'names and patterns' => [$patterns, ['app:report']];
        $others = ['app:report', 'messenger:consume', 'cache:warmup', 'assets:install'];
        yield 'a name only' => [['messenger:consume'], ['app:report', 'cache:clear', 'cache:warmup', 'assets:install']];
        yield 'a pattern in the middle' => [['*:clear'], $others];
        yield 'the prefix of a name is not a match' => [['cache'], self::COMMANDS];
        yield 'the end of a name is not a match' => [['cache:cl'], self::COMMANDS];
        yield 'no list' => [[], self::COMMANDS];
    }

    /**
     * @param list<string> $untraced
     * @param list<string> $traced
     */
    #[DataProvider('listProvider')]
    public function testWithTheSwitchUnsetTheListApplies(array $untraced, array $traced): void
    {
        self::assertSame($traced, $this->runCommands($untraced));
    }

    public function testTheSwitchOnTracesEveryCommandAndIgnoresTheList(): void
    {
        $this->setEnvironment(self::SWITCH, 'on');

        self::assertSame(self::COMMANDS, $this->runCommands(['messenger:consume', 'cache:*', 'assets:*']));
    }

    public function testTheSwitchOffTracesNoCommandWhateverTheList(): void
    {
        $this->setEnvironment(self::SWITCH, 'off');

        self::assertSame([], $this->runCommands([]));
    }

    public function testAnUnknownValueOfTheSwitchLeavesTheListInForce(): void
    {
        $this->setEnvironment(self::SWITCH, 'sometimes');

        self::assertSame(['app:report'], $this->runCommands(['messenger:consume', 'cache:*', 'assets:*']));
    }

    public function testRoadRunnerLeavesNoCommandTracedWhateverTheSwitchAndTheList(): void
    {
        $this->setEnvironment('RR_MODE', 'jobs');
        $this->setEnvironment(self::SWITCH, 'on');

        self::assertSame([], $this->runCommands([]));
    }

    public function testWhenTheSwitchCannotBeReadTheListDecides(): void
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

        try {
            $traced = $this->runCommands(['messenger:consume', 'cache:*', 'assets:*']);
        } finally {
            // the resolvers of the SDK cannot be removed
            $resolver->isBroken = false;
        }

        self::assertSame(['app:report'], $traced);
    }

    public function testAnAliasDoesNotChangeWhichCommandItIs(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, ['messenger:consume']);
        $command = new Command('app:report');
        $command->setAliases(['messenger:consume']);
        $command->setCode(static fn(): int => 0);
        $application->addCommands([$command]);

        $application->run(new ArrayInput(['command' => 'messenger:consume']), new BufferedOutput());

        self::assertSame(['app:report'], $this->names($recorder));
    }

    public function testAMarkedCommandGetsNoRootWhileTheSwitchIsUnset(): void
    {
        self::assertSame([], $this->runCommand(new MarkedCommand(), []));
    }

    public function testAnEmptyListLeavesAMarkedCommandUntraced(): void
    {
        self::assertSame([], $this->runCommands([], [new MarkedCommand()]));
    }

    public function testTheSwitchOnTracesAMarkedCommand(): void
    {
        $this->setEnvironment(self::SWITCH, 'on');

        self::assertSame(['app:daemon'], $this->runCommand(new MarkedCommand(), []));
    }

    public function testTheSwitchOffTracesNoMarkedAndNoUnmarkedCommand(): void
    {
        $this->setEnvironment(self::SWITCH, 'off');

        self::assertSame([], $this->runCommands([], [new MarkedCommand(), $this->plainCommand('app:job')]));
    }

    /**
     * FrameworkBundle wraps every command in one that measures it, with `bin/console --profile`.
     */
    public function testAMarkedCommandThatTheProfilerWrapsGetsNoRoot(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $application->addCommands([
            new TraceableCommand(new MarkedCommand(), new Stopwatch()),
            new TraceableCommand($this->plainCommand('app:job'), new Stopwatch()),
        ]);

        $application->run(new ArrayInput(['command' => 'app:daemon']), new BufferedOutput());
        $application->run(new ArrayInput(['command' => 'app:job']), new BufferedOutput());

        self::assertSame(['app:job'], $this->names($recorder));
    }

    public function testAMarkedCommandRunThroughAnAliasGetsNoRoot(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $command = new MarkedCommand();
        $command->setAliases(['app:daemon-alias']);
        $application->addCommands([$command]);

        $application->run(new ArrayInput(['command' => 'app:daemon-alias']), new BufferedOutput());

        self::assertSame([], $this->names($recorder));
    }

    public function testAClassThatExtendsAMarkedClassGetsNoRoot(): void
    {
        self::assertSame([], $this->runCommand(new ChildOfMarkedCommand('app:child'), []));
    }

    public function testAClassThatOnlyImplementsAMarkedInterfaceIsTraced(): void
    {
        self::assertSame(['app:interface'], $this->runCommand(new ImplementsMarkedInterfaceCommand(), []));
    }

    public function testAnUnmarkedCommandBesideAMarkedOneIsTraced(): void
    {
        self::assertSame(
            ['app:job'],
            $this->runCommands([], [new MarkedCommand(), $this->plainCommand('app:job')]),
        );
    }

    public function testTheListAndTheMarkAddUp(): void
    {
        self::assertSame(
            ['app:job'],
            $this->runCommands(['messenger:consume'], [
                new MarkedCommand(),
                $this->plainCommand('messenger:consume'),
                $this->plainCommand('app:job'),
            ]),
        );
    }

    public function testAMarkedInvokableClassGetsNoRoot(): void
    {
        self::skipBeforeSymfony73();
        $command = new Command('app:invokable');
        $command->setCode(new MarkedInvokable());

        self::assertSame([], $this->runCommand($command, []));
    }

    public function testAStaticMethodOfAMarkedClassMarksTheCommand(): void
    {
        self::skipBeforeSymfony73();
        $command = new Command('app:static');
        $command->setCode(MarkedStaticMethod::run(...));

        self::assertSame([], $this->runCommand($command, []));
    }

    public function testTheClassOfTheCommandDecidesWhateverClosureItRuns(): void
    {
        $command = new MarkedCommand('app:closure');
        $command->setCode((new UnmarkedService())->closure());

        self::assertSame([], $this->runCommand($command, []));
    }

    /**
     * A mark counts where it is written: a closure of a marked object is not a marked method.
     */
    public function testAClosureOfAMarkedObjectDoesNotMarkTheCommandThatRunsIt(): void
    {
        $command = new Command('app:closure');
        $command->setCode((new MarkedInvokable())->closure());

        self::assertSame(['app:closure'], $this->runCommand($command, []));
    }

    public function testAClosureOfAnUnmarkedObjectMarksNothing(): void
    {
        $command = new Command('app:closure');
        $command->setCode((new UnmarkedService())->closure());

        self::assertSame(['app:closure'], $this->runCommand($command, []));
    }

    public function testRoadRunnerLeavesMarkedAndUnmarkedCommandsUntraced(): void
    {
        $this->setEnvironment('RR_MODE', 'jobs');

        self::assertSame([], $this->runCommands([], [new MarkedCommand(), $this->plainCommand('app:job')]));
    }

    public function testWhenTheSwitchCannotBeReadTheListAndTheMarkDecide(): void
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

        try {
            $traced = $this->runCommands(['messenger:consume'], [
                new MarkedCommand(),
                $this->plainCommand('messenger:consume'),
                $this->plainCommand('app:job'),
            ]);
        } finally {
            $resolver->isBroken = false;
        }

        self::assertSame(['app:job'], $traced);
    }

    public function testACommandThatAMarkedDaemonRunsGetsItsOwnRoot(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $inner = $this->plainCommand('app:inner');
        $daemon = new MarkedCommand();
        $daemon->setCode(static fn(): int => (int) $daemon->getApplication()?->run(
            new ArrayInput(['command' => 'app:inner']),
            new BufferedOutput(),
        ));
        $application->addCommands([$daemon, $inner]);

        $application->run(new ArrayInput(['command' => 'app:daemon']), new BufferedOutput());

        self::assertSame(['app:inner'], $this->names($recorder));
    }

    public function testAMarkedMethodGetsNoRoot(): void
    {
        self::skipBeforeSymfony73();
        $command = new Command('app:method-daemon');
        $command->setCode([new MethodCommands(), 'daemon']);

        self::assertSame([], $this->runCommand($command, []));
    }

    public function testTheMarkOfAMethodIsFoundThroughTheClosureThatSymfonyRuns(): void
    {
        self::skipBeforeSymfony73();
        $command = new Command('app:method-daemon');
        $command->setCode((new MethodCommands())->daemon(...));

        self::assertSame([], $this->runCommand($command, []));
    }

    public function testAMarkedMethodDoesNotMarkItsSiblings(): void
    {
        self::skipBeforeSymfony73();
        $service = new MethodCommands();
        $daemon = new Command('app:method-daemon');
        $daemon->setCode($service->daemon(...));
        $job = new Command('app:method-job');
        $job->setCode($service->job(...));

        self::assertSame(['app:method-job'], $this->runCommands([], [$daemon, $job]));
    }

    public function testTheMarkOfAClassCoversEveryCommandOfItsMethods(): void
    {
        self::skipBeforeSymfony73();
        $service = new MarkedMethodCommands();
        $one = new Command('app:marked-class-one');
        $one->setCode($service->one(...));
        $two = new Command('app:marked-class-two');
        $two->setCode($service->two(...));

        self::assertSame([], $this->runCommands([], [$one, $two]));
    }

    public function testTheMarkOfAParentClassCoversTheMethodCommandsOfASubclass(): void
    {
        self::skipBeforeSymfony73();
        $command = new Command('app:marked-class-one');
        $command->setCode((new ChildOfMarkedMethodCommands())->one(...));

        self::assertSame([], $this->runCommand($command, []));
    }

    public function testAMarkedMethodRunThroughAnAliasGetsNoRoot(): void
    {
        self::skipBeforeSymfony73();
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $command = new Command('app:method-daemon');
        $command->setAliases(['app:method-alias']);
        $command->setCode((new MethodCommands())->daemon(...));
        $application->addCommands([$command]);

        $application->run(new ArrayInput(['command' => 'app:method-alias']), new BufferedOutput());

        self::assertSame([], $this->names($recorder));
    }

    public function testTheSwitchOnTracesAMarkedMethod(): void
    {
        self::skipBeforeSymfony73();
        $this->setEnvironment(self::SWITCH, 'on');
        $command = new Command('app:method-daemon');
        $command->setCode((new MethodCommands())->daemon(...));

        self::assertSame(['app:method-daemon'], $this->runCommand($command, []));
    }

    public function testTheMarkOfTheInvokeMethodCounts(): void
    {
        self::skipBeforeSymfony73();
        $command = new Command('app:invoke');
        $command->setCode(new MarkedInvokeMethod());

        self::assertSame([], $this->runCommand($command, []));
    }

    public function testAMethodWithoutTheMarkInAnUnmarkedClassIsTraced(): void
    {
        self::skipBeforeSymfony73();
        $command = new Command('app:method-job');
        $command->setCode((new MethodCommands())->job(...));

        self::assertSame(['app:method-job'], $this->runCommand($command, []));
    }

    private static function skipBeforeSymfony73(): void
    {
        if (!method_exists(Command::class, 'getCode')) {
            self::markTestSkipped('Symfony before 7.3 has no invokable commands and no Command::getCode()');
        }
    }

    /**
     * @param list<string> $untraced
     * @return list<string> the commands that got a root span
     */
    private function runCommand(Command $command, array $untraced): array
    {
        return $this->runCommands($untraced, [$command]);
    }

    private function plainCommand(string $name): Command
    {
        $command = new Command($name);
        $command->setCode(static fn(): int => 0);

        return $command;
    }

    /**
     * @param list<string> $untraced
     * @param list<Command>|null $commands
     * @return list<string> the commands that got a root span
     */
    private function runCommands(array $untraced, ?array $commands = null): array
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, $untraced);
        $commands ??= array_map($this->plainCommand(...), self::COMMANDS);
        foreach ($commands as $command) {
            $application->addCommands([$command]);
            $application->run(new ArrayInput(['command' => (string) $command->getName()]), new BufferedOutput());
        }

        return $this->names($recorder);
    }

    /**
     * @param list<string> $untraced
     */
    private function application(SpanRecorder $recorder, array $untraced): Application
    {
        $dispatcher = new EventDispatcher();
        $dispatcher->addSubscriber(new ConsoleTracer($recorder->tracerProvider(), $untraced));
        $application = new Application();
        $application->setDispatcher($dispatcher);
        $application->setAutoExit(false);

        return $application;
    }

    /**
     * @return list<string>
     */
    private function names(SpanRecorder $recorder): array
    {
        return array_map(static fn(ImmutableSpan $span) => $span->getName(), $recorder->finishedSpans());
    }
}

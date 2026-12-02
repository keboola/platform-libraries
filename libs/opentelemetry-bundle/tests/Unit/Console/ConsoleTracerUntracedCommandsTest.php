<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Generator;
use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use OpenTelemetry\SDK\Common\Configuration\Resolver\CompositeResolver;
use OpenTelemetry\SDK\Common\Configuration\Resolver\ResolverInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;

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

    /**
     * @param list<string> $untraced
     * @return list<string> the commands that got a root span
     */
    private function runCommands(array $untraced): array
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, $untraced);
        foreach (self::COMMANDS as $name) {
            $command = new Command($name);
            $command->setCode(static fn(): int => 0);
            $application->addCommands([$command]);
            $application->run(new ArrayInput(['command' => $name]), new BufferedOutput());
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

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Export\RootClientSpanFilterExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;

/**
 * The calls of a console command, through the real tracer and the filter of the root client spans.
 */
class ConsoleTracerRootClientSpansTest extends TestCase
{
    use SetsEnvironment;

    public function testAnUntracedCommandExportsOnlyItsOwnSpans(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, ['app:loop']);
        $application->addCommands([$this->workCommand('app:loop', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:loop']), new BufferedOutput());

        self::assertSame(['storage job'], $this->exported($recorder));
    }

    public function testATracedCommandKeepsTheCallsInsideItsRootSpan(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $application->addCommands([$this->workCommand('app:job', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:job']), new BufferedOutput());

        self::assertEqualsCanonicalizing(
            ['POST', 'failed poll', 'storage job', 'app:job'],
            $this->exported($recorder),
        );
    }

    public function testACommandWithTheSwitchOffExportsOnlyItsOwnSpans(): void
    {
        $this->setEnvironment('KBC_OTEL_TRACE_CLI', 'off');
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $application->addCommands([$this->workCommand('app:job', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:job']), new BufferedOutput());

        self::assertSame(['storage job'], $this->exported($recorder));
    }

    public function testACommandOfARoadRunnerWorkerExportsOnlyItsOwnSpans(): void
    {
        $this->setEnvironment('RR_MODE', 'jobs');
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $application->addCommands([$this->workCommand('app:job', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:job']), new BufferedOutput());

        self::assertSame(['storage job'], $this->exported($recorder));
    }

    public function testACommandInsideAnUntracedCommandExportsOnlyItsOwnSpans(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, ['app:outer', 'app:inner']);
        $outer = new Command('app:outer');
        $outer->setCode(function () use ($application): int {
            // doRun() dispatches the console events: Command::run() does not
            return $application->doRun(new ArrayInput(['command' => 'app:inner']), new BufferedOutput());
        });
        $application->addCommands([$this->workCommand('app:inner', $recorder), $outer]);

        $application->run(new ArrayInput(['command' => 'app:outer']), new BufferedOutput());

        self::assertSame(['storage job'], $this->exported($recorder));
    }

    private function workCommand(string $name, SpanRecorder $recorder): Command
    {
        $command = new Command($name);
        $command->setCode(static function () use ($recorder): int {
            $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
            $recorder->span('failed poll', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()
                ->setStatus(StatusCode::STATUS_ERROR)
                ->end();
            $recorder->span('storage job', 'app')->setSpanKind(SpanKind::KIND_INTERNAL)->startSpan()->end();

            return 0;
        });

        return $command;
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
    private function exported(SpanRecorder $recorder): array
    {
        $inner = new ScriptedSpanExporter([true]);
        (new RootClientSpanFilterExporter($inner))->export($recorder->finishedSpans())->await();

        return array_map(
            static fn(SpanDataInterface $span): string => $span->getName(),
            $inner->batches[0] ?? [],
        );
    }
}

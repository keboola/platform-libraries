<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Console\UntracedCommands;
use Keboola\OpenTelemetryBundle\Export\MessengerPollSpanFilterExporter;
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

class ConsoleTracerUntracedClientSpansTest extends TestCase
{
    use SetsEnvironment;

    protected function setUp(): void
    {
        parent::setUp();

        UntracedCommands::reset();
    }

    protected function tearDown(): void
    {
        UntracedCommands::reset();

        parent::tearDown();
    }

    public function testDropsTheSuccessfulRootClientSpansOfAnUntracedCommandAfterItEnded(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, ['app:loop']);
        $application->addCommands([$this->workCommand('app:loop', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:loop']), new BufferedOutput());

        // the exporter runs when the process ends, after the command: the batch processor has held the spans
        self::assertSame(['failed poll', 'storage job'], $this->exported($recorder));
    }

    public function testKeepsEveryRootClientSpanOfATracedCommand(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $application->addCommands([$this->workCommand('app:job', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:job']), new BufferedOutput());

        self::assertSame(['POST', 'failed poll', 'storage job', 'app:job'], $this->exported($recorder));
    }

    public function testDropsThemWhileTheSwitchIsOff(): void
    {
        $this->setEnvironment('KBC_OTEL_TRACE_CLI', 'off');
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $application->addCommands([$this->workCommand('app:job', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:job']), new BufferedOutput());

        self::assertSame(['failed poll', 'storage job'], $this->exported($recorder));
    }

    public function testDoesNotCountARoadRunnerWorker(): void
    {
        $this->setEnvironment('RR_MODE', 'jobs');
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, []);
        $application->addCommands([$this->workCommand('app:job', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:job']), new BufferedOutput());

        self::assertSame(['POST', 'failed poll', 'storage job'], $this->exported($recorder));
    }

    public function testACommandInsideAnUntracedCommandKeepsTheWindowOpenUntilTheOuterOneEnds(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, ['app:outer', 'app:inner']);
        $inner = $this->workCommand('app:inner', $recorder);
        $outer = new Command('app:outer');
        $outer->setCode(function () use ($application, $recorder): int {
            // doRun() dispatches the console events: Command::run() does not
            $application->doRun(new ArrayInput(['command' => 'app:inner']), new BufferedOutput());
            // the inner command has ended: this call still belongs to the outer one
            $recorder->span('GET', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

            return 0;
        });
        $application->addCommands([$inner, $outer]);

        $application->run(new ArrayInput(['command' => 'app:outer']), new BufferedOutput());

        self::assertSame(['failed poll', 'storage job'], $this->exported($recorder));
    }

    public function testKeepsWhatEndedAfterTheCommand(): void
    {
        $recorder = new SpanRecorder();
        $application = $this->application($recorder, ['app:loop']);
        $application->addCommands([$this->workCommand('app:loop', $recorder)]);

        $application->run(new ArrayInput(['command' => 'app:loop']), new BufferedOutput());
        $recorder->span('DELETE', 'pdo')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

        self::assertContains('DELETE', $this->exported($recorder));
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
        (new MessengerPollSpanFilterExporter($inner))->export($recorder->finishedSpans())->await();

        return array_map(
            static fn(SpanDataInterface $span): string => $span->getName(),
            $inner->batches[0] ?? [],
        );
    }
}

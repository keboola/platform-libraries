<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Keboola\OpenTelemetryBundle\Console\UntracedCommands;
use Keboola\OpenTelemetryBundle\Export\MessengerPollSpanFilterExporter;
use Keboola\OpenTelemetryBundle\Messenger\MessengerWorkers;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use PHPUnit\Framework\TestCase;

class MessengerPollSpanFilterExporterTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        MessengerWorkers::reset();
        UntracedCommands::reset();
    }

    protected function tearDown(): void
    {
        MessengerWorkers::reset();
        UntracedCommands::reset();

        parent::tearDown();
    }

    public function testDropsASuccessfulRootClientSpanInAWorker(): void
    {
        MessengerWorkers::started(1);
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

        $inner = new ScriptedSpanExporter([true]);
        self::assertTrue((new MessengerPollSpanFilterExporter($inner))->export($recorder->finishedSpans())->await());

        self::assertSame(0, $inner->calls, 'an export left with no spans sends no request');
    }

    public function testKeepsAFailedRootClientSpanInAWorker(): void
    {
        MessengerWorkers::started(1);
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();

        self::assertSame(['POST'], $this->export($recorder));
    }

    public function testKeepsASuccessfulClientSpanWithALocalParent(): void
    {
        MessengerWorkers::started(1);
        $recorder = new SpanRecorder();
        $parent = $recorder->span('CONSUME', 'app')->setSpanKind(SpanKind::KIND_CONSUMER)->startSpan();
        $scope = $parent->storeInContext(Context::getCurrent())->activate();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $scope->detach();
        $parent->end();

        self::assertSame(['POST', 'CONSUME'], $this->export($recorder));
    }

    public function testKeepsASuccessfulClientSpanWithARemoteParent(): void
    {
        MessengerWorkers::started(1);
        $recorder = new SpanRecorder();
        $remote = TraceContextPropagator::getInstance()->extract([
            'traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
        ]);
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->setParent($remote)->startSpan()->end();

        self::assertSame(['POST'], $this->export($recorder));
    }

    public function testKeepsRootSpansOfOtherKindsInAWorker(): void
    {
        MessengerWorkers::started(1);
        $recorder = new SpanRecorder();
        $kinds = [SpanKind::KIND_INTERNAL, SpanKind::KIND_SERVER, SpanKind::KIND_PRODUCER, SpanKind::KIND_CONSUMER];
        foreach ($kinds as $kind) {
            $recorder->span('kind ' . $kind)->setSpanKind($kind)->startSpan()->end();
        }

        self::assertSame(['kind 0', 'kind 2', 'kind 3', 'kind 4'], $this->export($recorder));
    }

    public function testKeepsARootClientSpanOutsideAWorker(): void
    {
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

        self::assertSame(['POST'], $this->export($recorder));
    }

    public function testKeepsARootClientSpanAfterTheLastWorkerStopped(): void
    {
        MessengerWorkers::started(1);
        MessengerWorkers::started(2);
        MessengerWorkers::stopped(2);
        MessengerWorkers::stopped(1);
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

        self::assertSame(['POST'], $this->export($recorder));
    }

    public function testDropsOnlyThePollsOfAMixedBatch(): void
    {
        MessengerWorkers::started(1);
        $recorder = new SpanRecorder();
        $recorder->span('poll', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $recorder->span('CONSUME', 'app')->setSpanKind(SpanKind::KIND_CONSUMER)->startSpan()->end();
        $recorder->span('failed poll', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();

        self::assertSame(['CONSUME', 'failed poll'], $this->export($recorder));
    }

    public function testDropsASuccessfulRootClientSpanThatEndedInAnUntracedCommand(): void
    {
        UntracedCommands::started(0);
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $recorder->span('storage job', 'app')->setSpanKind(SpanKind::KIND_INTERNAL)->startSpan()->end();
        $recorder->span('CONSUME', 'app')->setSpanKind(SpanKind::KIND_CONSUMER)->startSpan()->end();
        $recorder->span('failed', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();

        self::assertSame(['storage job', 'CONSUME', 'failed'], $this->export($recorder));
    }

    public function testStillDropsThePollAfterTheUntracedCommandEnded(): void
    {
        UntracedCommands::started(0);
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        UntracedCommands::ended(PHP_INT_MAX - 1);

        self::assertSame([], $this->export($recorder, 0));
    }

    public function testKeepsASuccessfulRootClientSpanThatEndedBeforeAnUntracedCommand(): void
    {
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        UntracedCommands::started(PHP_INT_MAX - 1);

        self::assertSame(['POST'], $this->export($recorder));
    }

    public function testKeepsAClientSpanWithAParentInAnUntracedCommand(): void
    {
        UntracedCommands::started(0);
        $recorder = new SpanRecorder();
        $parent = $recorder->span('unit', 'app')->setSpanKind(SpanKind::KIND_INTERNAL)->startSpan();
        $scope = $parent->storeInContext(Context::getCurrent())->activate();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $scope->detach();
        $parent->end();

        self::assertSame(['POST', 'unit'], $this->export($recorder));
    }

    public function testForgetsTheRunsThatEndedBeforeTheOldestSpanOfABatch(): void
    {
        UntracedCommands::started(0);
        UntracedCommands::ended(1);
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

        $this->export($recorder);

        self::assertFalse(UntracedCommands::covers(1), 'the run ended before every span that is still to come');
    }

    public function testPassesTheResultOfTheWrappedExporterOn(): void
    {
        $exporter = new MessengerPollSpanFilterExporter(new ScriptedSpanExporter([false]));

        self::assertFalse($exporter->export((new SpanRecorder())->finishedSpans())->await());
    }

    /**
     * @return list<string>
     */
    private function export(SpanRecorder $recorder, int $calls = 1): array
    {
        $inner = new ScriptedSpanExporter([true]);

        self::assertTrue((new MessengerPollSpanFilterExporter($inner))->export($recorder->finishedSpans())->await());
        if ($calls === 0) {
            self::assertSame(0, $inner->calls);

            return [];
        }

        return array_map(static fn(SpanDataInterface $span): string => $span->getName(), $inner->batches[0]);
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Keboola\OpenTelemetryBundle\Export\MessengerPollSpanFilterExporter;
use Keboola\OpenTelemetryBundle\Messenger\MessengerWorkers;
use Keboola\OpenTelemetryBundle\Messenger\WorkerContextListener;
use Keboola\OpenTelemetryBundle\Messenger\WorkerUnitListener;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStartedEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;

/**
 * The listeners of a worker and the filter of the polls, on one real SDK.
 */
class MessengerPollSpansTest extends WorkerListenerTestCase
{
    protected function setUp(): void
    {
        MessengerWorkers::reset();

        parent::setUp();
        $this->dispatcher->addSubscriber(new WorkerUnitListener());
    }

    protected function tearDown(): void
    {
        MessengerWorkers::reset();

        parent::tearDown();
    }

    protected function listener(): EventSubscriberInterface
    {
        return new WorkerContextListener();
    }

    protected function spanExporter(SpanExporterInterface $exporter): SpanExporterInterface
    {
        return new MessengerPollSpanFilterExporter($exporter);
    }

    public function testAnIdleWorkerExportsNothing(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        foreach ([1, 2, 3] as $ignored) {
            $this->poll();
            $this->dispatcher->dispatch(new WorkerRunningEvent($worker, true));
        }
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        self::assertSame(0, $this->exporter->calls);
    }

    public function testAFailedPollIsExportedWithItsError(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        $this->poll(fails: true);
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, true));

        self::assertSame(['poll'], $this->exportedNames());
        self::assertSame(StatusCode::STATUS_ERROR, $this->exporter->batches[0][0]->getStatus()->getCode());
    }

    public function testEverythingInsideAMessageIsExported(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        $this->poll();
        $message = $this->startSpan('CONSUME');
        $scope = $message->storeInContext(Context::getCurrent())->activate();
        $this->poll();
        $scope->detach();
        $message->end();
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));

        self::assertSame(['poll', 'CONSUME'], $this->exportedNames());
    }

    public function testAClientSpanAfterTheWorkerStoppedIsExported(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        $this->poll();
        $this->tracerProvider->forceFlush();

        self::assertSame(['poll'], $this->exportedNames());
    }

    private function poll(bool $fails = false): void
    {
        $span = $this->tracerProvider->getTracer('http')->spanBuilder('poll')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->startSpan();
        if ($fails) {
            $span->setStatus(StatusCode::STATUS_ERROR);
        }
        $span->end();
    }

    /**
     * @return list<string>
     */
    private function exportedNames(): array
    {
        $names = [];
        foreach ($this->exporter->batches as $batch) {
            foreach ($batch as $span) {
                $names[] = $span->getName();
            }
        }

        return $names;
    }
}

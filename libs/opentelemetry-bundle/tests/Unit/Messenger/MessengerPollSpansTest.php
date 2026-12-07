<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Keboola\OpenTelemetryBundle\Export\RootClientSpanFilterExporter;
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
        parent::setUp();
        $this->dispatcher->addSubscriber(new WorkerUnitListener());
    }

    protected function listener(): EventSubscriberInterface
    {
        return new WorkerContextListener();
    }

    protected function spanExporter(SpanExporterInterface $exporter): SpanExporterInterface
    {
        return new RootClientSpanFilterExporter($exporter);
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

    public function testAFailedPollIsNotExportedEither(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        $this->poll(fails: true);
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, true));

        self::assertSame(0, $this->exporter->calls);
    }

    public function testTheCallsInsideAMessageAreExportedWithItAndThePollsAreNot(): void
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

        self::assertEqualsCanonicalizing(['poll', 'CONSUME'], $this->exportedNames());
        self::assertCount(2, $this->exportedNames(), 'the poll before the message is not one of them');
    }

    public function testAClientSpanAfterTheWorkerStoppedIsNotExported(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        $this->poll();
        $this->tracerProvider->forceFlush();

        self::assertSame([], $this->exportedNames());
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

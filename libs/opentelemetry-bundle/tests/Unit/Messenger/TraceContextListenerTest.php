<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Generator;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextListener;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextStamp;
use Keboola\OpenTelemetryBundle\Messenger\WorkerUnitListener;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Ping;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextStorageScopeInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use RuntimeException;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Event\WorkerMessageFailedEvent;
use Symfony\Component\Messenger\Event\WorkerMessageHandledEvent;
use Symfony\Component\Messenger\Event\WorkerMessageReceivedEvent;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStartedEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;
use Symfony\Component\Messenger\EventListener\SendFailedMessageForRetryListener;
use Symfony\Component\Messenger\EventListener\SendFailedMessageToFailureTransportListener;

class TraceContextListenerTest extends WorkerListenerTestCase
{
    private const FIRST = '11111111111111111111111111111111';
    private const SECOND = '22222222222222222222222222222222';

    /** @var list<array{string, ?ContextStorageScopeInterface}> the trace id and the scope at each probe */
    private array $seen = [];

    protected function listener(): EventSubscriberInterface
    {
        return new TraceContextListener();
    }

    public function testAMessageIsHandledInTheContextThatItCarries(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        $this->dispatcher->dispatch(new WorkerMessageReceivedEvent(self::message(self::FIRST), 'async'));

        $current = Span::getCurrent()->getContext();
        self::assertSame(self::FIRST, $current->getTraceId());
        self::assertTrue($current->isRemote());

        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));

        self::assertSame($this->baseline, Context::storage()->scope());
    }

    public function testAMessageWithoutContextStartsWithoutASpan(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        $this->dispatcher->dispatch(new WorkerMessageReceivedEvent(self::message(self::FIRST), 'async'));
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));

        $this->dispatcher->dispatch(new WorkerMessageReceivedEvent(self::message(null), 'async'));

        self::assertFalse(Span::getCurrent()->getContext()->isValid());
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));
        self::assertSame($this->baseline, Context::storage()->scope());
    }

    public function testAMessageWithAnInvalidContextStartsWithoutASpan(): void
    {
        $envelope = new Envelope(new Ping(), [new TraceContextStamp(['traceparent' => 'garbage'])]);

        $this->dispatcher->dispatch(new WorkerMessageReceivedEvent($envelope, 'async'));

        self::assertFalse(Span::getCurrent()->getContext()->isValid());
    }

    public static function noContextProvider(): Generator
    {
        yield 'no headers' => [self::message(null)];
        yield 'an invalid header' => [new Envelope(new Ping(), [new TraceContextStamp(['traceparent' => 'garbage'])])];
    }

    #[DataProvider('noContextProvider')]
    public function testAMessageWithoutContextNeverJoinsTheSpanAroundTheWorker(Envelope $envelope): void
    {
        $worker = $this->worker();
        Context::storage()->attach($this->startSpan('command')->storeInContext(Context::getCurrent()));
        $around = Context::storage()->scope();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        $this->dispatcher->dispatch(new WorkerMessageReceivedEvent($envelope, 'async'));

        self::assertFalse(Span::getCurrent()->getContext()->isValid());
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));
        self::assertSame($around, Context::storage()->scope());
    }

    public function testTheOutcomeOfAMessageWithoutContextNeverJoinsTheSpanAroundTheWorker(): void
    {
        $worker = $this->worker();
        $this->probeOutcomes();
        Context::storage()->attach($this->startSpan('command')->storeInContext(Context::getCurrent()));
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        // the flush of a batch handler while the worker is idle
        $this->dispatcher->dispatch(self::failed(self::message(null)));

        self::assertSame([str_repeat('0', 32)], array_column($this->seen, 0));
    }

    /**
     * A batch handler gives the outcome of a message while another one is being handled.
     */
    public function testTheOutcomeOfAMessageIsInItsOwnContext(): void
    {
        $worker = $this->worker();
        $this->probeOutcomes();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        $this->dispatcher->dispatch(new WorkerMessageReceivedEvent(self::message(self::SECOND), 'async'));
        $received = Context::storage()->scope();

        foreach ([self::FIRST, null, self::SECOND] as $traceId) {
            $this->dispatcher->dispatch(self::failed(self::message($traceId)));
            self::assertSame($received, Context::storage()->scope());
            $this->dispatcher->dispatch(new WorkerMessageHandledEvent(self::message($traceId), 'async'));
            self::assertSame($received, Context::storage()->scope());
        }

        $none = str_repeat('0', 32);
        self::assertSame(
            [self::FIRST, self::FIRST, $none, $none, self::SECOND, self::SECOND],
            array_column($this->seen, 0),
        );
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));
        self::assertSame($this->baseline, Context::storage()->scope());
    }

    public function testAnOutcomeBetweenMessagesLeavesNoScope(): void
    {
        $worker = $this->worker();
        $this->probeOutcomes();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        // the flush of a batch handler while the worker is idle
        $this->dispatcher->dispatch(self::failed(self::message(self::FIRST)));

        self::assertSame([self::FIRST], array_column($this->seen, 0));
        self::assertSame($this->baseline, Context::storage()->scope());
    }

    public function testAVetoedMessageLeavesNoScope(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        $event = new WorkerMessageReceivedEvent(self::message(self::FIRST), 'async');
        $event->shouldHandle(false);

        $this->dispatcher->dispatch($event);
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));

        self::assertSame($this->baseline, Context::storage()->scope());
    }

    public function testTheMessageOfAnOuterWorkerStaysWhileAnInnerWorkerRuns(): void
    {
        $outer = $this->worker();
        $inner = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($outer));
        $this->dispatcher->dispatch(new WorkerMessageReceivedEvent(self::message(self::FIRST), 'async'));
        $outerScope = Context::storage()->scope();

        $this->dispatcher->dispatch(new WorkerStartedEvent($inner));
        $this->dispatcher->dispatch(new WorkerRunningEvent($inner, true));
        self::assertSame($outerScope, Context::storage()->scope());
        $this->dispatcher->dispatch(new WorkerMessageReceivedEvent(self::message(self::SECOND), 'async'));
        self::assertSame(self::SECOND, Span::getCurrent()->getContext()->getTraceId());
        $this->dispatcher->dispatch(new WorkerRunningEvent($inner, false));
        $this->dispatcher->dispatch(new WorkerStoppedEvent($inner));

        self::assertSame($outerScope, Context::storage()->scope());
        $this->dispatcher->dispatch(new WorkerRunningEvent($outer, false));
        self::assertSame($this->baseline, Context::storage()->scope());
    }

    public function testKeepsTheScopesInsideTheUnit(): void
    {
        $this->dispatcher->addSubscriber(new WorkerUnitListener());
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        foreach ([self::FIRST, null, self::SECOND] as $traceId) {
            $this->dispatcher->dispatch(new WorkerMessageReceivedEvent(self::message($traceId), 'async'));
            $this->dispatcher->dispatch(self::failed(self::message($traceId)));
            $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));
            self::assertFalse(Span::getCurrent()->getContext()->isValid());
        }
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));
        self::assertSame($this->baseline, Context::storage()->scope());

        // the unit warns when something detached the scope on which it began
        self::assertSame([], $this->log->records);
    }

    public function testCoversTheRetryAndTheFailureTransport(): void
    {
        $listener = new TraceContextListener();
        // the priorities of the listeners of Messenger, from a dispatcher: their notation differs between versions
        $retry = self::priorityOfClass(SendFailedMessageForRetryListener::class);
        $failureTransport = self::priorityOfClass(SendFailedMessageToFailureTransportListener::class);

        $attach = self::priorityOf($listener, WorkerMessageFailedEvent::class, 'onOutcome');
        $detach = self::priorityOf($listener, WorkerMessageFailedEvent::class, 'onOutcomeEnd');

        self::assertGreaterThan(max($retry, $failureTransport), $attach);
        self::assertLessThan(min($retry, $failureTransport), $detach);
    }

    public function testDetachesTheMessageBeforeTheUnitEnds(): void
    {
        self::assertGreaterThan(
            self::priorityOf(new WorkerUnitListener(), WorkerRunningEvent::class, 'onStartedOrRunning'),
            self::priorityOf(new TraceContextListener(), WorkerRunningEvent::class, 'onRunning'),
        );
    }

    /**
     * @param class-string<EventSubscriberInterface> $class
     */
    private static function priorityOfClass(string $class): int
    {
        /** @var mixed $subscription its shape differs between the versions of Messenger */
        $subscription = $class::getSubscribedEvents()[WorkerMessageFailedEvent::class];
        $priority = is_array($subscription) ? $subscription['priority'] ?? $subscription[1] ?? null : null;
        self::assertIsInt($priority);

        return $priority;
    }

    private function probeOutcomes(): void
    {
        $probe = function (): void {
            $this->seen[] = [Span::getCurrent()->getContext()->getTraceId(), Context::storage()->scope()];
        };
        $this->dispatcher->addListener(WorkerMessageFailedEvent::class, $probe);
        $this->dispatcher->addListener(WorkerMessageHandledEvent::class, $probe);
    }

    private static function message(?string $traceId): Envelope
    {
        return new Envelope(new Ping(), $traceId === null ? [] : [
            new TraceContextStamp(['traceparent' => sprintf('00-%s-b7ad6b7169203331-01', $traceId)]),
        ]);
    }

    private static function failed(Envelope $envelope): WorkerMessageFailedEvent
    {
        return new WorkerMessageFailedEvent($envelope, 'async', new RuntimeException('failed'));
    }
}

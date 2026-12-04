<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Keboola\OpenTelemetryBundle\Messenger\MessengerWorkers;
use Keboola\OpenTelemetryBundle\Messenger\WorkerContextListener;
use Keboola\OpenTelemetryBundle\Messenger\WorkerUnitListener;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextInterface;
use OpenTelemetry\Context\ContextStorageScopeInterface;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStartedEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;

class WorkerContextListenerTest extends WorkerListenerTestCase
{
    protected function setUp(): void
    {
        MessengerWorkers::reset();

        parent::setUp();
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

    public function testAWorkerIsRunningFromItsStartToItsStop(): void
    {
        $worker = $this->worker();
        self::assertFalse(MessengerWorkers::isRunning());

        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, true));
        self::assertTrue(MessengerWorkers::isRunning());

        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));
        self::assertFalse(MessengerWorkers::isRunning());
    }

    public function testStaysRunningUntilTheLastWorkerStops(): void
    {
        $outer = $this->worker();
        $inner = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($outer));
        $this->dispatcher->dispatch(new WorkerStartedEvent($inner));

        $this->dispatcher->dispatch(new WorkerStoppedEvent($inner));
        self::assertTrue(MessengerWorkers::isRunning());

        $this->dispatcher->dispatch(new WorkerStoppedEvent($outer));
        self::assertFalse(MessengerWorkers::isRunning());
    }

    public function testAnInnerWorkerThatFailedDoesNotKeepTheOuterOneRunning(): void
    {
        $outer = $this->worker();
        $inner = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($outer));
        $this->dispatcher->dispatch(new WorkerStartedEvent($inner));

        $this->dispatcher->dispatch(new WorkerStoppedEvent($outer));

        self::assertFalse(MessengerWorkers::isRunning());
    }

    public function testTheWorkOfAWorkerNeverJoinsTheSpanAroundIt(): void
    {
        $worker = $this->worker();
        $key = Context::createKey('app');
        $around = $this->attachCommandSpan(Context::getCurrent()->with($key, 'value'));

        $events = [new WorkerStartedEvent($worker), new WorkerRunningEvent($worker, false)];
        foreach ([...$events, new WorkerRunningEvent($worker, true)] as $event) {
            $this->dispatcher->dispatch($event);

            // what the worker does between two messages, such as a query of its transport
            self::assertFalse(Span::getCurrent()->getContext()->isValid());
            // only the span goes: the rest of the context stays, such as a configuration of the SDK held in it
            self::assertSame('value', Context::getCurrent()->get($key));
        }
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        self::assertSame($around, Context::storage()->scope());
    }

    public function testStaysAroundTheUnitsOfTheWorker(): void
    {
        $this->dispatcher->addSubscriber(new WorkerUnitListener());
        $worker = $this->worker();
        $around = $this->attachCommandSpan(Context::getCurrent());
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        foreach ([false, true, false] as $isIdle) {
            // a scope that nothing detaches, which the end of the unit does
            Context::storage()->attach(Context::getCurrent());
            $this->dispatcher->dispatch(new WorkerRunningEvent($worker, $isIdle));

            self::assertFalse(Span::getCurrent()->getContext()->isValid());
        }
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        self::assertSame($around, Context::storage()->scope());
        self::assertSame([], $this->log->records);
    }

    public function testAnInnerWorkerThatFailedLeavesNothingBehindTheOuterOne(): void
    {
        $this->dispatcher->addSubscriber(new WorkerUnitListener());
        $outer = $this->worker();
        $inner = $this->worker();
        $around = $this->attachCommandSpan(Context::getCurrent());
        $this->dispatcher->dispatch(new WorkerStartedEvent($outer));
        // the inner worker throws, so it never says that it stopped
        $this->dispatcher->dispatch(new WorkerStartedEvent($inner));

        $this->dispatcher->dispatch(new WorkerRunningEvent($outer, false));
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
        $this->dispatcher->dispatch(new WorkerStoppedEvent($outer));

        self::assertSame($around, Context::storage()->scope());
        self::assertSame([], $this->log->records);
    }

    public function testAWorkerThatRunsAgainAfterAFailureEndsClean(): void
    {
        $this->dispatcher->addSubscriber(new WorkerUnitListener());
        $worker = $this->worker();
        $around = $this->attachCommandSpan(Context::getCurrent());
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        self::assertSame($around, Context::storage()->scope());
        self::assertSame([], $this->log->records);
    }

    public function testAWorkerInsideAWorkerRemovesOnlyItsOwnScope(): void
    {
        $outer = $this->worker();
        $inner = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($outer));
        $message = $this->attachCommandSpan(Context::getCurrent());

        $this->dispatcher->dispatch(new WorkerStartedEvent($inner));
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
        $this->dispatcher->dispatch(new WorkerStoppedEvent($inner));

        self::assertSame($message, Context::storage()->scope());
    }

    public function testBeginsBeforeTheUnitAndEndsAfterIt(): void
    {
        $listener = new WorkerContextListener();
        $units = new WorkerUnitListener();

        self::assertGreaterThan(
            self::priorityOf($units, WorkerStartedEvent::class, 'onStartedOrRunning'),
            self::priorityOf($listener, WorkerStartedEvent::class, 'onStarted'),
        );
        self::assertLessThan(
            self::priorityOf($units, WorkerStoppedEvent::class, 'onStopped'),
            self::priorityOf($listener, WorkerStoppedEvent::class, 'onStopped'),
        );
    }

    private function attachCommandSpan(ContextInterface $context): ?ContextStorageScopeInterface
    {
        Context::storage()->attach($this->startSpan('command')->storeInContext($context));

        return Context::storage()->scope();
    }
}

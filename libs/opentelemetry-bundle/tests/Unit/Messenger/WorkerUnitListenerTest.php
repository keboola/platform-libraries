<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Keboola\OpenTelemetryBundle\Messenger\WorkerUnitListener;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\Context\Context;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStartedEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;
use Symfony\Component\Messenger\Worker;

class WorkerUnitListenerTest extends WorkerListenerTestCase
{
    protected function listener(): EventSubscriberInterface
    {
        return new WorkerUnitListener();
    }

    public function testEachRunOfTheWorkerEndsAUnitAndBeginsTheNextOne(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        foreach (['first', 'second', 'third'] as $number => $name) {
            $span = $this->startSpan($name);
            // a scope that nothing detaches
            Context::storage()->attach($span->storeInContext(Context::getCurrent()));
            $span->end();
            self::assertSame($number, $this->exporter->calls, 'nothing is exported before the unit ends');

            $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));

            self::assertFalse(Span::getCurrent()->getContext()->isValid());
            self::assertSame($number + 1, $this->exporter->calls);
            self::assertCount(1, $this->exporter->batches[$number]);
        }
        self::assertSame([], $this->log->records);
    }

    public function testNoUnitJoinsTheSpanAroundTheWorker(): void
    {
        $worker = $this->worker();
        $key = Context::createKey('app');
        $command = $this->startSpan('command')->storeInContext(Context::getCurrent());
        Context::storage()->attach($command->with($key, 'value'));
        $around = Context::storage()->scope();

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
        self::assertSame([], $this->log->records);
    }

    public function testAnIdleWorkerExportsNothing(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));

        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, true));
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, true));
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        self::assertSame(0, $this->exporter->calls);
        self::assertSame($this->baseline, Context::storage()->scope());
    }

    public function testTheStopOfTheWorkerEndsTheLastUnit(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        $this->dispatcher->dispatch(new WorkerRunningEvent($worker, false));
        // as the flush of a batch handler when the worker stops
        $span = $this->startSpan('batch');
        Context::storage()->attach($span->storeInContext(Context::getCurrent()));
        $span->end();

        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        self::assertSame($this->baseline, Context::storage()->scope());
        self::assertSame(1, $this->exporter->calls);
    }

    public function testAWorkerInsideAWorkerEndsOnlyItsOwnUnits(): void
    {
        $outer = $this->worker();
        $inner = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($outer));
        $message = $this->startSpan('outer message');
        Context::storage()->attach($message->storeInContext(Context::getCurrent()));
        $messageScope = Context::storage()->scope();

        $this->dispatcher->dispatch(new WorkerStartedEvent($inner));
        $this->dispatcher->dispatch(new WorkerRunningEvent($inner, true));
        Context::storage()->attach(Context::getCurrent());
        $this->dispatcher->dispatch(new WorkerRunningEvent($inner, false));
        $this->dispatcher->dispatch(new WorkerStoppedEvent($inner));

        self::assertSame($messageScope, Context::storage()->scope());

        $message->end();
        $this->dispatcher->dispatch(new WorkerRunningEvent($outer, false));
        $this->dispatcher->dispatch(new WorkerStoppedEvent($outer));

        self::assertSame($this->baseline, Context::storage()->scope());
        self::assertSame([], $this->log->records);
    }

    public function testAnInnerWorkerThatFailedIsEndedBeforeTheOuterOne(): void
    {
        $outer = $this->worker();
        $inner = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($outer));
        Context::storage()->attach(Context::getCurrent());
        // the inner worker throws, so it never says that it stopped
        $this->dispatcher->dispatch(new WorkerStartedEvent($inner));
        Context::storage()->attach(Context::getCurrent());

        $this->dispatcher->dispatch(new WorkerRunningEvent($outer, false));
        $this->dispatcher->dispatch(new WorkerStoppedEvent($outer));

        self::assertSame($this->baseline, Context::storage()->scope());
        self::assertSame([], $this->log->records);
    }

    public function testAWorkerThatRunsAgainAfterAFailureStartsAfresh(): void
    {
        $worker = $this->worker();
        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        Context::storage()->attach(Context::getCurrent());

        $this->dispatcher->dispatch(new WorkerStartedEvent($worker));
        $this->dispatcher->dispatch(new WorkerStoppedEvent($worker));

        self::assertSame($this->baseline, Context::storage()->scope());
        self::assertSame([], $this->log->records);
    }

    public function testEndsAUnitAfterTheOtherListeners(): void
    {
        foreach ([WorkerStartedEvent::class, WorkerRunningEvent::class, WorkerStoppedEvent::class] as $event) {
            $method = $event === WorkerStoppedEvent::class ? 'onStopped' : 'onStartedOrRunning';
            // below ResetServicesListener of Messenger, which has -1024
            self::assertLessThan(-1024, self::priorityOf(new WorkerUnitListener(), $event, $method));
        }
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextStorageScopeInterface;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Event\WorkerMessageFailedEvent;
use Symfony\Component\Messenger\Event\WorkerMessageHandledEvent;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStartedEvent;

/**
 * Watches the scopes around the listeners of the package, and stops a worker that has nothing left to do.
 */
class Probe implements EventSubscriberInterface
{
    private const IDLE_RUNS = 3;

    /** @var list<string> the messages that a handler got */
    public array $handled = [];
    /** @var list<bool> after each run: whether only the scopes of the start of the worker are left */
    public array $restored = [];
    /** @var list<bool> the same before the unit ends, which shows what the package itself leaves */
    public array $restoredBeforeUnitEnd = [];
    /** @var list<bool> after each outcome: whether its listeners left the scopes as they found them */
    public array $outcomes = [];
    public int $idleRuns = 0;

    /** the scope on which the first unit begins */
    private ?ContextStorageScopeInterface $start = null;
    /** the scope of the unit that is running */
    private ?ContextStorageScopeInterface $unit = null;
    private ?ContextStorageScopeInterface $beforeOutcome = null;
    private int $idleInARow = 0;

    public static function getSubscribedEvents(): array
    {
        $outcome = [['beforeOutcome', 2000], ['afterOutcome', -2000]];

        return [
            WorkerStartedEvent::class => [['beforeFirstUnit', 8192], ['onStarted', -8192]],
            WorkerMessageHandledEvent::class => $outcome,
            WorkerMessageFailedEvent::class => $outcome,
            WorkerRunningEvent::class => [['beforeUnitEnd', -2000], ['onRunning', -8192]],
        ];
    }

    public function record(string $message): void
    {
        $this->handled[] = $message;
    }

    public function beforeFirstUnit(): void
    {
        $this->start = Context::storage()->scope();
    }

    public function onStarted(): void
    {
        $this->unit = Context::storage()->scope();
    }

    public function beforeOutcome(): void
    {
        $this->beforeOutcome = Context::storage()->scope();
    }

    public function afterOutcome(): void
    {
        $this->outcomes[] = Context::storage()->scope() === $this->beforeOutcome;
    }

    public function beforeUnitEnd(): void
    {
        $this->restoredBeforeUnitEnd[] = Context::storage()->scope() === $this->unit;
    }

    public function onRunning(WorkerRunningEvent $event): void
    {
        // below the scope of the new unit there has to be only what the worker started with
        $unit = Context::storage()->scope();
        $context = Context::getCurrent();
        $unit?->detach();
        $this->restored[] = Context::storage()->scope() === $this->start;
        Context::storage()->attach($context);
        $this->unit = Context::storage()->scope();

        if (!$event->isWorkerIdle()) {
            $this->idleInARow = 0;

            return;
        }
        $this->idleRuns++;
        if (++$this->idleInARow === self::IDLE_RUNS) {
            $event->getWorker()->stop();
        }
    }
}

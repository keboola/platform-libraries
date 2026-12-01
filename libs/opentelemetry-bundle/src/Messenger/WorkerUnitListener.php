<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Messenger;

use Keboola\OpenTelemetryBundle\UnitBoundary;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\Context\Context;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStartedEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;
use Symfony\Component\Messenger\Worker;

/**
 * Makes each message of a Messenger worker one unit of work (record 0031).
 */
class WorkerUnitListener implements EventSubscriberInterface
{
    // last, so that the unit holds what the other listeners do
    private const PRIORITY = -4096;

    /** @var array<int, UnitBoundary> by the id of the worker, the innermost last */
    private array $units = [];

    public static function getSubscribedEvents(): array
    {
        return [
            WorkerStartedEvent::class => ['onStartedOrRunning', self::PRIORITY],
            // after each message, and each time an idle worker has found nothing
            WorkerRunningEvent::class => ['onStartedOrRunning', self::PRIORITY],
            WorkerStoppedEvent::class => ['onStopped', self::PRIORITY],
        ];
    }

    public function onStartedOrRunning(WorkerStartedEvent|WorkerRunningEvent $event): void
    {
        $this->end($event->getWorker());
        $this->units[spl_object_id($event->getWorker())] = UnitBoundary::begin();
        // the work of a worker must not join the span around it, such as that of messenger:consume, which would put
        // every message into one trace (record 0019); the end of the unit detaches this scope
        Context::storage()->attach(Span::getInvalid()->storeInContext(Context::getCurrent()));
    }

    public function onStopped(WorkerStoppedEvent $event): void
    {
        $this->end($event->getWorker());
    }

    private function end(Worker $worker): void
    {
        $id = spl_object_id($worker);
        if (!isset($this->units[$id])) {
            return;
        }

        // units must end in the reverse order of their start: first those of inner workers that never stopped
        while (($innermost = array_key_last($this->units)) !== null) {
            $this->units[$innermost]->end();
            unset($this->units[$innermost]);
            if ($innermost === $id) {
                return;
            }
        }
    }
}

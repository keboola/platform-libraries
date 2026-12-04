<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Messenger;

use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ScopeInterface;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Event\WorkerStartedEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;

/**
 * Removes the span around a Messenger worker, such as that of messenger:consume, from the context while the worker
 * runs, so that its messages and the polling of its transport do not join one trace (record 0019).
 *
 * @internal
 */
class WorkerContextListener implements EventSubscriberInterface
{
    // around the units of WorkerUnitListener, which has -4096: the end of a unit detaches what was attached since
    // its start, so this scope has to be attached before the first unit and detached after the last one
    private const START = -4095;
    private const STOP = -4097;

    /** @var array<int, ScopeInterface> by the id of the worker, the innermost last */
    private array $scopes = [];

    public static function getSubscribedEvents(): array
    {
        return [
            WorkerStartedEvent::class => ['onStarted', self::START],
            WorkerStoppedEvent::class => ['onStopped', self::STOP],
        ];
    }

    public function onStarted(WorkerStartedEvent $event): void
    {
        MessengerWorkers::started(spl_object_id($event->getWorker()));
        // a worker that failed, and so never stopped, keeps its scope: its unit began on it
        $this->scopes[spl_object_id($event->getWorker())] ??= Context::storage()->attach(
            Span::getInvalid()->storeInContext(Context::getCurrent()),
        );
    }

    public function onStopped(WorkerStoppedEvent $event): void
    {
        $id = spl_object_id($event->getWorker());
        MessengerWorkers::stopped($id);
        if (!isset($this->scopes[$id])) {
            return;
        }

        // first those of inner workers that never stopped
        while (($innermost = array_key_last($this->scopes)) !== null) {
            $this->scopes[$innermost]->detach();
            MessengerWorkers::stopped($innermost);
            unset($this->scopes[$innermost]);
            if ($innermost === $id) {
                return;
            }
        }
    }
}

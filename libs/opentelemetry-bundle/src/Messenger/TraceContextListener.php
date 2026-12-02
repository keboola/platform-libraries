<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Messenger;

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextInterface;
use OpenTelemetry\Context\ScopeInterface;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Event\WorkerMessageFailedEvent;
use Symfony\Component\Messenger\Event\WorkerMessageHandledEvent;
use Symfony\Component\Messenger\Event\WorkerMessageReceivedEvent;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStartedEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;
use Throwable;

/**
 * Makes the trace context that a message carries current while the worker works on that message (record 0019).
 * A message without one starts a trace of its own.
 *
 * There are two pairs: WorkerMessageReceivedEvent and WorkerRunningEvent around the message, and, inside it, the
 * start and the end of the listeners of its outcome. A batch handler gives the outcome of one message while another
 * one is being handled, or between two messages.
 *
 * @internal
 */
class TraceContextListener implements EventSubscriberInterface
{
    // before and after the listeners that send a failed message again, which have 100 and -100
    private const FIRST = 1000;
    private const LAST = -1000;

    private ?ScopeInterface $messageScope = null;
    /** the context without that of the message */
    private ?ContextInterface $baseContext = null;
    private ?ScopeInterface $outcomeScope = null;
    /** @var list<array{?ScopeInterface, ?ContextInterface}> the messages of the workers around the innermost one */
    private array $outer = [];

    public static function getSubscribedEvents(): array
    {
        $outcome = [['onOutcome', self::FIRST], ['onOutcomeEnd', self::LAST]];

        return [
            WorkerStartedEvent::class => ['onStarted', self::FIRST],
            WorkerMessageReceivedEvent::class => ['onReceived', self::FIRST],
            WorkerMessageHandledEvent::class => $outcome,
            WorkerMessageFailedEvent::class => $outcome,
            // also the only event after a message that a listener vetoed, or that a batch handler holds
            WorkerRunningEvent::class => ['onRunning', self::FIRST],
            WorkerStoppedEvent::class => ['onStopped', self::FIRST],
        ];
    }

    public function onStarted(): void
    {
        $this->outer[] = [$this->messageScope, $this->baseContext];
        $this->messageScope = $this->baseContext = null;
    }

    public function onReceived(WorkerMessageReceivedEvent $event): void
    {
        $this->onRunning();

        $this->baseContext = Context::getCurrent();
        $this->messageScope = $this->attach($event->getEnvelope(), $this->baseContext);
    }

    public function onOutcome(WorkerMessageHandledEvent|WorkerMessageFailedEvent $event): void
    {
        $this->onOutcomeEnd();

        $this->outcomeScope = $this->attach($event->getEnvelope(), $this->baseContext ?? Context::getCurrent());
    }

    public function onOutcomeEnd(): void
    {
        $this->outcomeScope?->detach();
        $this->outcomeScope = null;
    }

    public function onRunning(): void
    {
        $this->onOutcomeEnd();
        $this->messageScope?->detach();
        $this->messageScope = $this->baseContext = null;
    }

    public function onStopped(): void
    {
        $this->onRunning();
        [$this->messageScope, $this->baseContext] = array_pop($this->outer) ?? [null, null];
    }

    // not Context::activate(): while assertions are on, its scopes report any other order of detaching as an error
    private function attach(Envelope $envelope, ContextInterface $base): ScopeInterface
    {
        // without the span around the worker, such as that of messenger:consume, which must never get a message
        $context = Span::getInvalid()->storeInContext($base);
        $carrier = $envelope->last(TraceContextStamp::class)?->carrier;
        if ($carrier !== null) {
            try {
                $context = Globals::propagator()->extract($carrier, context: $context);
            } catch (Throwable) {
                // tracing is best effort
            }
        }

        return Context::storage()->attach($context);
    }
}

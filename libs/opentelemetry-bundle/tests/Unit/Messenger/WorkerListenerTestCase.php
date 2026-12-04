<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextStorageScopeInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;
use OpenTelemetry\SDK\Trace\SpanProcessor\BatchSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Messenger\MessageBus;
use Symfony\Component\Messenger\Worker;

/**
 * A listener on a real event dispatcher, with a real SDK that exports only when it is flushed.
 */
abstract class WorkerListenerTestCase extends TestCase
{
    protected ScriptedSpanExporter $exporter;
    protected TracerProvider $tracerProvider;
    protected ArrayLogWriter $log;
    protected EventDispatcher $dispatcher;
    protected ?ContextStorageScopeInterface $baseline = null;
    private ?ContextStorageScopeInterface $before = null;

    protected function setUp(): void
    {
        parent::setUp();

        $this->log = new ArrayLogWriter();
        Logging::setLogWriter($this->log);
        $this->exporter = new ScriptedSpanExporter([]);
        $this->tracerProvider = new TracerProvider(new BatchSpanProcessor(
            $this->spanExporter($this->exporter),
            Clock::getDefault(),
        ));
        $this->before = Context::storage()->scope();
        Context::storage()->attach(
            Configurator::create()
                ->withTracerProvider($this->tracerProvider)
                ->withPropagator(TraceContextPropagator::getInstance())
                ->storeInContext(),
        );
        $this->baseline = Context::storage()->scope();
        $this->dispatcher = new EventDispatcher();
        $this->dispatcher->addSubscriber($this->listener());
    }

    protected function tearDown(): void
    {
        while (($scope = Context::storage()->scope()) !== null && $scope !== $this->before) {
            $scope->detach();
        }
        Logging::reset();

        parent::tearDown();
    }

    protected function spanExporter(SpanExporterInterface $exporter): SpanExporterInterface
    {
        return $exporter;
    }

    abstract protected function listener(): EventSubscriberInterface;

    protected function worker(): Worker
    {
        return new Worker([], new MessageBus(), $this->dispatcher);
    }

    /**
     * @param non-empty-string $name
     */
    protected function startSpan(string $name): SpanInterface
    {
        return $this->tracerProvider->getTracer('test')->spanBuilder($name)->startSpan();
    }

    protected static function priorityOf(EventSubscriberInterface $listener, string $event, string $method): int
    {
        $dispatcher = new EventDispatcher();
        $dispatcher->addSubscriber($listener);
        $priority = $dispatcher->getListenerPriority($event, [$listener, $method]);
        self::assertNotNull($priority, sprintf('%s does not listen to %s', $method, $event));

        return $priority;
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\RoadRunner;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use Nyholm\Psr7\Factory\Psr17Factory;
use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\SpanProcessor\BatchSpanProcessor;
use OpenTelemetry\SDK\Trace\SpanProcessorInterface;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\Attributes\RunTestsInSeparateProcesses;
use PHPUnit\Framework\TestCase;
use Spiral\RoadRunner\Http\HttpWorker;
use Spiral\RoadRunner\Http\HttpWorkerInterface;
use Spiral\RoadRunner\Http\PSR7Worker;
use Spiral\RoadRunner\Http\Request;
use Spiral\RoadRunner\WorkerInterface;

/**
 * A worker process has one loop, so each test needs a process of its own.
 */
#[RunTestsInSeparateProcesses]
class WorkerLoopHookTest extends TestCase
{
    public function testWaitingForARequestEndsTheUnitOfThePreviousOne(): void
    {
        $exporter = new ScriptedSpanExporter([]);
        $configuration = $this->useExporter($exporter);
        $worker = $this->createMock(HttpWorkerInterface::class);
        $worker->waitRequest();
        $baseline = Context::storage()->scope();
        $span = $this->startSpan('request');
        Context::storage()->attach($span->storeInContext(Context::getCurrent()));
        $span->end();
        self::assertSame(0, $exporter->calls);

        $worker->waitRequest();

        self::assertSame($baseline, Context::storage()->scope());
        self::assertSame(1, $exporter->calls);
        $configuration->detach();
    }

    public function testTheFirstWaitKeepsTheScopesOfTheCaller(): void
    {
        $configuration = $this->useExporter(new ScriptedSpanExporter([]));
        $span = $this->startSpan('boot');
        $scope = $span->activate();

        $this->createMock(HttpWorkerInterface::class)->waitRequest();

        self::assertSame($span, Span::getCurrent());
        $scope->detach();
        $configuration->detach();
    }

    public function testTheWorkersOfRoadRunnerEndOneUnitPerWait(): void
    {
        $processor = $this->createMock(SpanProcessorInterface::class);
        // three waits end two units
        $processor->expects(self::exactly(2))->method('forceFlush')->willReturn(true);
        $configuration = Configurator::create()->withTracerProvider(new TracerProvider($processor))->activate();
        $roadRunner = $this->createMock(WorkerInterface::class);
        $roadRunner->method('waitPayload')->willReturn(null);
        $factory = new Psr17Factory();
        $psr7 = new PSR7Worker($roadRunner, $factory, $factory, $factory);

        $psr7->waitRequest();
        $psr7->waitRequest();
        $psr7->waitRequest();

        $configuration->detach();
    }

    public function testTheHttpWorkerOfRoadRunnerIsCovered(): void
    {
        $processor = $this->createMock(SpanProcessorInterface::class);
        $processor->expects(self::once())->method('forceFlush')->willReturn(true);
        $configuration = Configurator::create()->withTracerProvider(new TracerProvider($processor))->activate();
        $roadRunner = $this->createMock(WorkerInterface::class);
        $roadRunner->method('waitPayload')->willReturn(null);
        $worker = new HttpWorker($roadRunner);

        $worker->waitRequest();
        $worker->waitRequest();

        $configuration->detach();
    }

    public function testAWorkerThatWrapsAnotherExportsASpanOnce(): void
    {
        $exporter = new ScriptedSpanExporter([]);
        $configuration = $this->useExporter($exporter);
        $roadRunner = $this->createMock(WorkerInterface::class);
        $roadRunner->method('waitPayload')->willReturn(null);
        $wrapper = new class (new HttpWorker($roadRunner)) implements HttpWorkerInterface {
            public function __construct(private readonly HttpWorker $worker)
            {
            }

            public function waitRequest(): ?Request
            {
                return $this->worker->waitRequest();
            }

            public function respond(
                int $status,
                string|Generator $body,
                array $headers = [],
                bool $endOfStream = true,
            ): void {
            }

            public function getWorker(): WorkerInterface
            {
                return $this->worker->getWorker();
            }
        };
        $wrapper->waitRequest();
        $baseline = Context::storage()->scope();
        $span = $this->startSpan('request');
        Context::storage()->attach($span->storeInContext(Context::getCurrent()));
        $span->end();

        $wrapper->waitRequest();

        self::assertSame($baseline, Context::storage()->scope());
        self::assertSame(1, $exporter->calls);
        $configuration->detach();
    }

    private function useExporter(ScriptedSpanExporter $exporter): ScopeInterface
    {
        return Configurator::create()
            ->withTracerProvider(new TracerProvider(new BatchSpanProcessor($exporter, Clock::getDefault())))
            ->activate();
    }

    /**
     * @param non-empty-string $name
     */
    private function startSpan(string $name): SpanInterface
    {
        return Globals::tracerProvider()->getTracer('test')->spanBuilder($name)->startSpan();
    }
}

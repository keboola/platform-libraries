<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;

/**
 * Records the spans that code makes with the tracer provider of Globals.
 */
trait RecordsGlobalSpans
{
    private SpanRecorder $recorder;
    private ScopeInterface $recorderScope;

    protected function setUp(): void
    {
        parent::setUp();

        $this->recorder = new SpanRecorder();
        $this->recorderScope = Context::storage()->attach(Configurator::create()
            ->withTracerProvider($this->recorder->tracerProvider())
            ->storeInContext(Context::getCurrent()));
    }

    protected function tearDown(): void
    {
        $this->recorderScope->detach();

        parent::tearDown();
    }

    /**
     * @return array<string, ImmutableSpan> the finished spans by their names
     */
    private function spansByName(): array
    {
        $spans = [];
        foreach ($this->recorder->finishedSpans() as $span) {
            $spans[$span->getName()] = $span;
        }

        return $spans;
    }

    /**
     * @return list<string> the names of the finished spans, in the order of their ends
     */
    private function spanNames(): array
    {
        return array_map(static fn(ImmutableSpan $span): string => $span->getName(), $this->recorder->finishedSpans());
    }
}

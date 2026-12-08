<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use ArrayObject;
use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use OpenTelemetry\API\Trace\SpanBuilderInterface;
use OpenTelemetry\SDK\Resource\ResourceInfo;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;

/**
 * Makes finished spans with the real SDK.
 */
class SpanRecorder
{
    /** @var ArrayObject<int, ImmutableSpan> */
    private ArrayObject $storage;
    private TracerProvider $tracerProvider;

    public function __construct(?ResourceInfo $resource = null)
    {
        $this->storage = new ArrayObject();
        $this->tracerProvider = new TracerProvider(
            new SimpleSpanProcessor(new InMemoryExporter($this->storage)),
            resource: $resource,
        );
    }

    /**
     * @param non-empty-string $name
     * @param non-empty-string $scope
     */
    public function span(string $name, string $scope = 'test'): SpanBuilderInterface
    {
        return $this->tracerProvider->getTracer($scope)->spanBuilder($name);
    }

    public function tracerProvider(): TracerProvider
    {
        return $this->tracerProvider;
    }

    /**
     * What the exporter lets through: the finished spans without those of the traces that a console run dropped.
     *
     * @return list<ImmutableSpan>
     */
    public function exportedSpans(): array
    {
        return array_values(array_filter(
            $this->finishedSpans(),
            static fn(ImmutableSpan $span): bool => !DroppedTraces::has($span->getTraceId()),
        ));
    }

    /**
     * @return list<ImmutableSpan>
     */
    public function finishedSpans(): array
    {
        return array_values($this->storage->getArrayCopy());
    }
}

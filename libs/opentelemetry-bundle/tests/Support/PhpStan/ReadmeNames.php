<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\PhpStan;

use Keboola\OpenTelemetryBundle\Naming\Attr;
use Keboola\OpenTelemetryBundle\Naming\SpanName;
use Keboola\OpenTelemetryBundle\Tracing\Spans;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\TracerInterface;
use stdClass;

/**
 * Not run: PHPStan analyses here how README.md uses the naming helpers, so that a service can write the same.
 */
class ReadmeNames
{
    public function names(TracerInterface $tracer, SpanInterface $span, string $eventName): void
    {
        $name = SpanName::known('process', $eventName, ['job.created', 'job.deleted']);
        $tracer->spanBuilder($name)->startSpan();
        $span->setAttribute(Attr::app('event'), $eventName);
    }

    public function traceMethod(string $eventName): void
    {
        Spans::traceMethod(
            stdClass::class,
            'processEvent',
            onStart: static fn(): array => [
                'name' => 'process ' . $eventName,
                'attributes' => [Attr::app('event') => $eventName],
            ],
        );
    }
}

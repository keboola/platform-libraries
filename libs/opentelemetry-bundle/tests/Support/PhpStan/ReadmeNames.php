<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\PhpStan;

use Keboola\OpenTelemetryBundle\Naming\Attr;
use Keboola\OpenTelemetryBundle\Naming\SpanName;
use Keboola\OpenTelemetryBundle\Tracing\Spans;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\TracerInterface;

/**
 * Not run: PHPStan analyses here how README.md uses the naming helpers and traces a method, so that a service can
 * write the same.
 */
class ReadmeNames
{
    public function names(TracerInterface $tracer, SpanInterface $span, string $eventName): void
    {
        $name = SpanName::known('process', $eventName, ['job.created', 'job.deleted']);
        $tracer->spanBuilder($name)->startSpan();
        $span->setAttribute(Attr::app('event'), $eventName);
    }

    public function traceMethod(Registry $registry): void
    {
        Spans::traceMethod(
            EventProcessor::class,
            'processEvent',
            // the name holds the event only once the registry knows it; null means no span
            onStart: static function ($processor, array $args) use ($registry): ?array {
                $event = $args[0];
                if (!$event instanceof Event || !$registry->has($event->getName())) {
                    return null;
                }

                return [
                    'name' => 'process ' . $event->getName(),
                    'attributes' => [Attr::app('event') => $event->getName()],
                ];
            },
        );
    }
}

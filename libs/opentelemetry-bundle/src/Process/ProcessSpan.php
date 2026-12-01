<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Process;

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\Propagation\TextMapPropagatorInterface;

/**
 * The root span of a command line process, such as a script or a job in its own container (record 0030).
 */
class ProcessSpan
{
    private const INSTRUMENTATION_NAME = 'keboola.opentelemetry_bundle.process';

    /**
     * Starts the span of the process and makes it the current one. The package ends it when the process ends.
     *
     * The trace is continued from the first valid context of: the carrier, the environment variables
     * TRACEPARENT and TRACESTATE. Without one, a new trace starts.
     *
     * @param non-empty-string $name
     * @param array<string, string> $carrier for example `['traceparent' => '00-…']`
     */
    public static function start(string $name, array $carrier = []): SpanInterface
    {
        $propagator = Globals::propagator();
        // an extraction keeps the context it is given when its carrier holds no valid one
        $parent = $propagator->extract(self::environmentCarrier($propagator));
        $parent = $propagator->extract($carrier, null, $parent);

        $span = Globals::tracerProvider()
            ->getTracer(self::INSTRUMENTATION_NAME)
            ->spanBuilder($name)
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->setParent($parent)
            ->startSpan();
        // not activate(): the package detaches this scope at shutdown, and a debug scope would report that
        Context::storage()->attach($span->storeInContext($parent));

        return $span;
    }

    /**
     * @return array<string, string>
     */
    private static function environmentCarrier(TextMapPropagatorInterface $propagator): array
    {
        $carrier = [];
        foreach ($propagator->fields() as $field) {
            $value = getenv(strtoupper(strtr($field, '-', '_')));
            if ($value !== false) {
                $carrier[$field] = $value;
            }
        }

        return $carrier;
    }
}

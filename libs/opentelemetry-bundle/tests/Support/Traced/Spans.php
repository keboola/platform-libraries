<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanInterface;

class Spans
{
    /**
     * @param non-empty-string $name
     * @param 0|1|2|3|4 $kind
     */
    public static function start(string $name, int $kind): SpanInterface
    {
        return Globals::tracerProvider()->getTracer('test')->spanBuilder($name)->setSpanKind($kind)->startSpan();
    }

    /**
     * @return array<string, string>
     */
    public static function carrier(): array
    {
        $carrier = [];
        Globals::propagator()->inject($carrier);

        $headers = [];
        foreach ((array) $carrier as $name => $value) {
            $headers[(string) $name] = is_string($value) ? $value : '';
        }

        return $headers;
    }
}

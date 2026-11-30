<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanContext;
use OpenTelemetry\API\Trace\TraceFlags;

trait ActiveSpan
{
    private const TRACE_ID = '0af7651916cd43dd8448eb211c80319c';
    private const SPAN_ID = 'b7ad6b7169203331';

    /**
     * @template T
     * @param callable(): T $callback
     * @return T
     */
    private function inSpan(
        callable $callback,
        string $traceId = self::TRACE_ID,
        string $spanId = self::SPAN_ID,
        int $traceFlags = TraceFlags::SAMPLED,
    ): mixed {
        $scope = Span::wrap(SpanContext::create($traceId, $spanId, $traceFlags))->activate();

        try {
            return $callback();
        } finally {
            $scope->detach();
        }
    }
}

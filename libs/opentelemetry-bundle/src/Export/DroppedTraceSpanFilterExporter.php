<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\CompletedFuture;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;

/**
 * Drops the spans of the traces that a console run made provisional and then dropped (record 0044).
 *
 * @internal
 */
class DroppedTraceSpanFilterExporter implements SpanExporterInterface
{
    public function __construct(private readonly SpanExporterInterface $exporter)
    {
    }

    /**
     * @return FutureInterface<bool>
     */
    public function export(iterable $batch, ?CancellationInterface $cancellation = null): FutureInterface
    {
        $kept = [];
        $isDropped = false;
        $ended = [];
        foreach ($batch as $span) {
            if (DroppedTraces::has($span->getTraceId())) {
                $isDropped = true;
                if (DroppedTraces::isRunSpan($span->getTraceId(), $span->getSpanId())) {
                    $ended[] = $span->getTraceId();
                }
            } else {
                $kept[] = $span;
            }
        }
        foreach ($ended as $traceId) {
            DroppedTraces::forget($traceId);
        }
        if ($isDropped && $kept === []) {
            return new CompletedFuture(true);
        }

        return $this->exporter->export($kept, $cancellation);
    }

    public function shutdown(?CancellationInterface $cancellation = null): bool
    {
        return $this->exporter->shutdown($cancellation);
    }

    public function forceFlush(?CancellationInterface $cancellation = null): bool
    {
        return $this->exporter->forceFlush($cancellation);
    }
}

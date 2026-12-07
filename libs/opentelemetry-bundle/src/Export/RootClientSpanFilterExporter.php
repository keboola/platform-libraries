<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use OpenTelemetry\API\Trace\SpanContextValidator;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\CompletedFuture;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;

/**
 * Drops the client spans that have no parent: a call that no span of the application surrounds (record 0043).
 *
 * @internal
 */
class RootClientSpanFilterExporter implements SpanExporterInterface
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
        foreach ($batch as $span) {
            if ($this->isRootClientSpan($span)) {
                $isDropped = true;
            } else {
                $kept[] = $span;
            }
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

    private function isRootClientSpan(SpanDataInterface $span): bool
    {
        return $span->getKind() === SpanKind::KIND_CLIENT
            && !SpanContextValidator::isValidSpanId($span->getParentSpanId());
    }
}

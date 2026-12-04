<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Messenger\MessengerWorkers;
use OpenTelemetry\API\Trace\SpanContextValidator;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\CompletedFuture;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;

/**
 * In a Messenger worker, drops the successful client spans that have no parent: the polls of the transport
 * (record 0040).
 *
 * @internal
 */
class MessengerPollSpanFilterExporter implements SpanExporterInterface
{
    public function __construct(private readonly SpanExporterInterface $exporter)
    {
    }

    /**
     * @return FutureInterface<bool>
     */
    public function export(iterable $batch, ?CancellationInterface $cancellation = null): FutureInterface
    {
        if (MessengerWorkers::isRunning()) {
            $kept = [];
            foreach ($batch as $span) {
                if (!$this->isSuccessfulRootClientSpan($span)) {
                    $kept[] = $span;
                }
            }
            if ($kept === []) {
                return new CompletedFuture(true);
            }
            $batch = $kept;
        }

        return $this->exporter->export($batch, $cancellation);
    }

    public function shutdown(?CancellationInterface $cancellation = null): bool
    {
        return $this->exporter->shutdown($cancellation);
    }

    public function forceFlush(?CancellationInterface $cancellation = null): bool
    {
        return $this->exporter->forceFlush($cancellation);
    }

    private function isSuccessfulRootClientSpan(SpanDataInterface $span): bool
    {
        return $span->getKind() === SpanKind::KIND_CLIENT
            && !SpanContextValidator::isValidSpanId($span->getParentSpanId())
            && $span->getStatus()->getCode() !== StatusCode::STATUS_ERROR;
    }
}

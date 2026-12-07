<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Console\UntracedCommands;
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
 * In a Messenger worker, and for the spans that ended while a console command without a root span ran, drops the
 * successful client spans that have no parent: the polls of the transport and the loose calls of a daemon
 * (records 0040 and 0043).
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
        $isWorker = MessengerWorkers::isRunning();
        $kept = [];
        $isDropped = false;
        $oldest = null;
        foreach ($batch as $span) {
            $oldest = min($oldest ?? PHP_INT_MAX, $span->getEndEpochNanos());
            if ($this->isSuccessfulRootClientSpan($span) && ($isWorker || $this->endedInUntracedCommand($span))) {
                $isDropped = true;
            } else {
                $kept[] = $span;
            }
        }
        if ($oldest !== null) {
            // spans reach the exporter in the order in which they ended
            UntracedCommands::forgetBefore($oldest);
        }
        if ($isDropped && $kept === []) {
            return new CompletedFuture(true);
        }
        $batch = $kept;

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

    private function endedInUntracedCommand(SpanDataInterface $span): bool
    {
        return UntracedCommands::covers($span->getEndEpochNanos());
    }

    private function isSuccessfulRootClientSpan(SpanDataInterface $span): bool
    {
        return $span->getKind() === SpanKind::KIND_CLIENT
            && !SpanContextValidator::isValidSpanId($span->getParentSpanId())
            && $span->getStatus()->getCode() !== StatusCode::STATUS_ERROR;
    }
}

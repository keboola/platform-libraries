<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Redaction\ResourceRedactor;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;
use Throwable;

/**
 * Hands only redacted spans to the wrapped exporter (record 0027).
 */
class RedactingSpanExporter implements SpanExporterInterface
{
    use LogsMessagesTrait;

    private readonly ResourceRedactor $resourceRedactor;

    public function __construct(private readonly SpanExporterInterface $exporter)
    {
        $this->resourceRedactor = new ResourceRedactor();
    }

    /**
     * @return FutureInterface<bool>
     */
    public function export(iterable $batch, ?CancellationInterface $cancellation = null): FutureInterface
    {
        $redacted = [];
        foreach ($batch as $span) {
            try {
                $redacted[] = new RedactedSpanData($span, $this->resourceRedactor);
            } catch (Throwable $e) {
                // only the class: the message may quote what could not be redacted
                self::logError('Span dropped, it could not be redacted', ['error' => $e::class]);
            }
        }

        return $this->exporter->export($redacted, $cancellation);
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

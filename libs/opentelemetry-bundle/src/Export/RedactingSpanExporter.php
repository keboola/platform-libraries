<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Redaction\RedactionAreas;
use Keboola\OpenTelemetryBundle\Redaction\ResourceRedactor;
use Keboola\OpenTelemetryBundle\Sdk\ExportSettings;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;
use Throwable;

/**
 * Hands only redacted spans to the wrapped exporter (records 0027 and 0035).
 *
 * @internal
 */
class RedactingSpanExporter implements SpanExporterInterface
{
    use LogsMessagesTrait;

    private static bool $warnedUnknown = false;

    private readonly RedactionAreas $areas;
    private readonly ResourceRedactor $resourceRedactor;

    public function __construct(private readonly SpanExporterInterface $exporter, ?RedactionAreas $areas = null)
    {
        $this->areas = $areas ?? RedactionAreas::all();
        $this->resourceRedactor = new ResourceRedactor($this->areas);
    }

    /**
     * The exporter itself while `KBC_OTEL_REDACTION` turns every area off.
     */
    public static function wrap(SpanExporterInterface $exporter): SpanExporterInterface
    {
        $areas = ExportSettings::current()->redaction;
        if ($areas->unknown && !self::$warnedUnknown) {
            self::$warnedUnknown = true;
            self::logWarning(sprintf(
                'The value of %s is unknown, so redaction is on in every area. Use on, off or a comma separated list'
                . ' of the areas %s.',
                ExportSettings::REDACTION,
                implode(', ', RedactionAreas::ALL),
            ));
        }
        if ($areas->isNone()) {
            return $exporter;
        }

        return new self($exporter, $areas);
    }

    /**
     * @return FutureInterface<bool>
     */
    public function export(iterable $batch, ?CancellationInterface $cancellation = null): FutureInterface
    {
        $redacted = [];
        foreach ($batch as $span) {
            try {
                $redacted[] = new RedactedSpanData($span, $this->resourceRedactor, $this->areas);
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

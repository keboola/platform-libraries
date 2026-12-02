<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Redaction\ResourceRedactor;
use Keboola\OpenTelemetryBundle\Sdk\ExportSettings;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;
use Throwable;

/**
 * Hands only redacted spans to the wrapped exporter (record 0027).
 *
 * @internal
 */
class RedactingSpanExporter implements SpanExporterInterface
{
    use LogsMessagesTrait;

    public const OFF_WARNING = 'redaction is off: secrets in URLs, SQL, headers and error messages are exported';

    private static bool $warnedOff = false;

    private readonly ResourceRedactor $resourceRedactor;

    public function __construct(private readonly SpanExporterInterface $exporter)
    {
        $this->resourceRedactor = new ResourceRedactor();
    }

    /**
     * The exporter itself while `KBC_OTEL_REDACTION` is off, with one warning for each process. Only for local
     * debugging.
     */
    public static function wrap(SpanExporterInterface $exporter): SpanExporterInterface
    {
        if (ExportSettings::current()->redaction) {
            return new self($exporter);
        }

        if (!self::$warnedOff) {
            self::$warnedOff = true;
            self::logWarning('KBC_OTEL_REDACTION is off, so ' . self::OFF_WARNING);
        }

        return $exporter;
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

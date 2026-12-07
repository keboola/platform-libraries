<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Sdk\ExportSettings;
use OpenTelemetry\Contrib\Otlp\SpanExporterFactory;
use OpenTelemetry\SDK\Trace\SpanExporter\SpanExporterFactoryInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;

/**
 * The `otlp` span exporter of the package.
 *
 * @internal
 */
class OtlpSpanExporterFactory implements SpanExporterFactoryInterface
{
    public function create(): SpanExporterInterface
    {
        // Filtered before redaction, so no time is spent on dropped spans. The breaker is outermost, so a
        // paused export costs nothing at all.
        $exporter = new DroppedTraceSpanFilterExporter(new MessengerPollSpanFilterExporter(
            new PdoHelperSpanFilterExporter(
                RedactingSpanExporter::wrap(
                    (new SpanExporterFactory(new FailFastOtlpTransportFactory()))->create(),
                ),
            ),
        ));
        $settings = ExportSettings::current();
        if (!$settings->breaker) {
            return $exporter;
        }

        return new CircuitBreakingSpanExporter($exporter, $settings->breakerPauseSeconds);
    }
}

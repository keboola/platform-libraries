<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Sdk\Switches;
use OpenTelemetry\Contrib\Otlp\SpanExporterFactory;
use OpenTelemetry\SDK\Trace\SpanExporter\SpanExporterFactoryInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;

/**
 * The `otlp` span exporter of the package.
 */
class OtlpSpanExporterFactory implements SpanExporterFactoryInterface
{
    public function create(): SpanExporterInterface
    {
        // Filtered before redaction, so no time is spent on dropped spans. The breaker is outermost, so a
        // paused export costs nothing at all.
        $exporter = new PdoHelperSpanFilterExporter(
            RedactingSpanExporter::wrap(
                (new SpanExporterFactory(new FailFastOtlpTransportFactory()))->create(),
            ),
        );
        if (!Switches::isOn('KBC_OTEL_EXPORT_BREAKER', true)) {
            return $exporter;
        }

        return new CircuitBreakingSpanExporter(
            $exporter,
            Switches::positiveInteger(
                'KBC_OTEL_EXPORT_BREAKER_PAUSE',
                CircuitBreakingSpanExporter::DEFAULT_PAUSE_SECONDS,
            ),
        );
    }
}

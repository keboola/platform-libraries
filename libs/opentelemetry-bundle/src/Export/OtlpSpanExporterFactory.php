<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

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
        return new CircuitBreakingSpanExporter(
            new PdoHelperSpanFilterExporter(
                new RedactingSpanExporter(
                    (new SpanExporterFactory(new FailFastOtlpTransportFactory()))->create(),
                ),
            ),
        );
    }
}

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
        $exporter = RedactingSpanExporter::wrap(
            (new SpanExporterFactory(new FailFastOtlpTransportFactory()))->create(),
        );
        $settings = ExportSettings::current();
        if ($settings->breaker) {
            $exporter = new CircuitBreakingSpanExporter($exporter, $settings->breakerPauseSeconds);
        }

        // Filtered before redaction, so no time is spent on dropped spans. The breaker is inside the filters: a batch
        // of which they leave nothing is not sent, and must not count as a success.
        return new DroppedTraceSpanFilterExporter(new RootClientSpanFilterExporter(
            new PdoHelperSpanFilterExporter($exporter),
        ));
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use OpenTelemetry\Contrib\Otlp\StdoutSpanExporterFactory;
use OpenTelemetry\SDK\Trace\SpanExporter\SpanExporterFactoryInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;

/**
 * The `otlp/stdout` span exporter of the package: its output reaches the logs of a service.
 *
 * @internal
 */
class OtlpStdoutSpanExporterFactory implements SpanExporterFactoryInterface
{
    public function create(): SpanExporterInterface
    {
        return RedactingSpanExporter::wrap((new StdoutSpanExporterFactory())->create());
    }
}

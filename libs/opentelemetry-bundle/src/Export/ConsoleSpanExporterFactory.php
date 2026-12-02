<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use OpenTelemetry\SDK\Trace\SpanExporter\ConsoleSpanExporterFactory as SdkConsoleSpanExporterFactory;
use OpenTelemetry\SDK\Trace\SpanExporter\SpanExporterFactoryInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;

/**
 * The `console` span exporter of the package: its output reaches the logs of a service.
 *
 * @internal
 */
class ConsoleSpanExporterFactory implements SpanExporterFactoryInterface
{
    public function create(): SpanExporterInterface
    {
        return RedactingSpanExporter::wrap((new SdkConsoleSpanExporterFactory())->create());
    }
}

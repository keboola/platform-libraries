<?php

declare(strict_types=1);

// Builds every span exporter of the package twice, as a process that builds them more than once does.
require $argv[1];

use Keboola\OpenTelemetryBundle\Export\ConsoleSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Export\OtlpStdoutSpanExporterFactory;

foreach ([1, 2] as $_) {
    (new OtlpSpanExporterFactory())->create();
    (new ConsoleSpanExporterFactory())->create();
    (new OtlpStdoutSpanExporterFactory())->create();
}
echo 'done';

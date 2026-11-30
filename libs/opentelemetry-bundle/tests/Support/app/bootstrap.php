<?php

declare(strict_types=1);

// What the package did while Composer loaded it. The argument is the path of the autoloader.
require $argv[1];

use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\Contrib\Otlp\Registrar;
use OpenTelemetry\SDK\Common\Configuration\Configuration;
use OpenTelemetry\SDK\Registry;

$factory = Registry::spanExporterFactory('otlp')::class;
// the registration of exporter-otlp when the tbachert/spi plugin does not run
(new Registrar())->register();

echo json_encode([
    'factory' => $factory,
    'factoryAfterRegistrar' => Registry::spanExporterFactory('otlp')::class,
    'clock' => Clock::getDefault()::class,
    'hasPropagatorDefault' => Configuration::has('OTEL_PROPAGATORS'),
]);

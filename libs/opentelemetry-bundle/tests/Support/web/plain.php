<?php

declare(strict_types=1);

// A web script without a framework.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use OpenTelemetry\API\Globals;

Globals::tracerProvider()->getTracer('test')->spanBuilder('plain')->startSpan()->end();

echo json_encode([
    'pid' => getmypid(),
    'apcu' => function_exists('apcu_enabled') && apcu_enabled(),
    'extensions' => get_loaded_extensions(),
]);

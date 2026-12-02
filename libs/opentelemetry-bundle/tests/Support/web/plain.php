<?php

declare(strict_types=1);

// A web script without a framework.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use OpenTelemetry\API\Globals;

Globals::tracerProvider()->getTracer('test')->spanBuilder('plain')->startSpan()->end();

// time in which other requests need other processes or threads
usleep(1000 * (int) filter_var($_GET['sleep_ms'] ?? 0, FILTER_VALIDATE_INT));

echo json_encode([
    'pid' => getmypid(),
    'thread' => (int) basename((string) readlink('/proc/thread-self')),
    'zts' => (bool) PHP_ZTS,
    'apcu' => function_exists('apcu_enabled') && apcu_enabled(),
    'extensions' => get_loaded_extensions(),
]);

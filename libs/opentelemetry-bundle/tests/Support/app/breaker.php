<?php

declare(strict_types=1);

// Exports five times with one circuit breaker: a failure, a success, and two failures, which pause it.
require $argv[1];

use Keboola\OpenTelemetryBundle\Export\CircuitBreakingSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;

$inner = new ScriptedSpanExporter([false, true, false, false, true]);
$breaker = new CircuitBreakingSpanExporter($inner);
for ($i = 0; $i < 5; $i++) {
    $breaker->export([])->await();
}

echo json_encode(['apcu' => function_exists('apcu_enabled') && apcu_enabled(), 'calls' => $inner->calls]);

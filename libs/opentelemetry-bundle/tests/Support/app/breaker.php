<?php

declare(strict_types=1);

// Exports three times with one circuit breaker whose first two exports fail.
require $argv[1];

use Keboola\OpenTelemetryBundle\Export\CircuitBreakingSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;

$inner = new ScriptedSpanExporter([false, false, true]);
$breaker = new CircuitBreakingSpanExporter($inner);
$breaker->export([])->await();
$breaker->export([])->await();
$breaker->export([])->await();

echo json_encode(['apcu' => function_exists('apcu_enabled') && apcu_enabled(), 'calls' => $inner->calls]);

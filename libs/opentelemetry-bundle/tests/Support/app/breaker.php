<?php

declare(strict_types=1);

// Exports five times with one circuit breaker: a failure, a success, and two failures, which pause it. Then a second
// breaker fails twice, more than two pauses apart, and exports once more.
require $argv[1];

use Keboola\OpenTelemetryBundle\Export\CircuitBreakingSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;

$now = 0;
$clock = static function () use (&$now): int {
    return $now;
};
$inner = new ScriptedSpanExporter([false, true, false, false, true]);
$breaker = new CircuitBreakingSpanExporter($inner, nanoTime: $clock);
for ($i = 0; $i < 5; $i++) {
    $breaker->export([])->await();
}

$aged = new ScriptedSpanExporter([false, false, true]);
$agedBreaker = new CircuitBreakingSpanExporter($aged, nanoTime: $clock);
$agedBreaker->export([])->await();
$now += 61 * 1_000_000_000;
$agedBreaker->export([])->await();
$agedBreaker->export([])->await();

echo json_encode([
    'apcu' => function_exists('apcu_enabled') && apcu_enabled(),
    'calls' => $inner->calls,
    'agedCalls' => $aged->calls,
]);

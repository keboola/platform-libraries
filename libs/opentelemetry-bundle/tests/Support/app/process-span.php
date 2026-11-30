<?php

declare(strict_types=1);

// A command line script with a process span. Arguments: the autoloader; the carrier comes from TEST_CARRIER, the
// way to end from TEST_END.
require $argv[1];

use Keboola\OpenTelemetryBundle\Process\ProcessSpan;
use OpenTelemetry\API\Globals;

$tracer = Globals::tracerProvider()->getTracer('test');

// registered before the process span, as a cleanup of an application often is
register_shutdown_function(static function () use ($tracer): void {
    $tracer->spanBuilder('cleanup')->startSpan()->end();
});

/** @var array<string, string> $carrier */
$carrier = json_decode(getenv('TEST_CARRIER') ?: '[]', true, 512, JSON_THROW_ON_ERROR);
ProcessSpan::start('my-script', $carrier);

$tracer->spanBuilder('work')->startSpan()->end();
$outgoing = [];
Globals::propagator()->inject($outgoing);
echo json_encode(['outgoing' => $outgoing]);

switch (getenv('TEST_END')) {
    case 'exit':
        exit(3);
    case 'exception':
        throw new RuntimeException('SECRET-CANARY in the message');
    case 'memory':
        ini_set('memory_limit', '32M');
        $text = str_repeat('x', 64 * 1024 * 1024);
        break;
}

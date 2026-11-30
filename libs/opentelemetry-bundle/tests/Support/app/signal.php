<?php

declare(strict_types=1);

// A command line script that waits for a signal. Arguments: the autoloader. TEST_INSTALL=false leaves the signals
// alone; TEST_WORK says how the script waits; TEST_SLOW_SHUTDOWN makes a shutdown function of the script last.
require $argv[1];

use Keboola\OpenTelemetryBundle\Process\ProcessSpan;
use Keboola\OpenTelemetryBundle\Process\SignalExit;
use OpenTelemetry\API\Globals;

$tracer = Globals::tracerProvider()->getTracer('test');

if (getenv('TEST_SLOW_SHUTDOWN') !== false) {
    register_shutdown_function(static function (): void {
        echo "shutting down\n";
        // a signal interrupts a sleep, so one call is not enough
        for ($end = hrtime(true) + 1_000_000_000; hrtime(true) < $end;) {
            usleep(10_000);
        }
        echo "shut down\n";
    });
}

$installed = getenv('TEST_INSTALL') === 'false' ? null : SignalExit::install();

ProcessSpan::start('my-script');
$tracer->spanBuilder('finished')->startSpan()->end();
$work = $tracer->spanBuilder('work')->startSpan();
$scope = $work->activate();

echo 'installed: ', json_encode($installed), "\n";
echo "ready\n";

switch (getenv('TEST_WORK')) {
    case 'sleep':
        sleep(30);
        echo "the sleep returned\n";
        break;
    case 'compute':
        for ($end = hrtime(true) + 30_000_000_000; hrtime(true) < $end;) {
            $hash = hash('sha256', 'work');
        }
        break;
    case 'finally':
        try {
            sleep(30);
        } finally {
            echo "finally\n";
        }
        break;
    case 'nothing':
        break;
    default:
        usleep(500_000);
}

$work->end();
$scope->detach();
echo "done\n";

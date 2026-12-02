<?php

declare(strict_types=1);

// The canary scenario as a command line script with a process span. Its name holds the host and a token that an
// application should not put there.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use Keboola\OpenTelemetryBundle\Log\TraceContextFormatter;
use Keboola\OpenTelemetryBundle\Log\TraceContextProcessor;
use Keboola\OpenTelemetryBundle\Process\ProcessSpan;
use Keboola\OpenTelemetryBundle\Process\SignalExit;
use Keboola\OpenTelemetryBundle\Tests\Support\Canary\Canaries;
use Keboola\OpenTelemetryBundle\Tests\Support\Canary\Scenario;
use Monolog\Formatter\JsonFormatter;
use Monolog\Handler\StreamHandler;
use Monolog\Logger;
use OpenTelemetry\API\Globals;

SignalExit::install();
$span = ProcessSpan::start(sprintf(
    'import https://user:%s@files.example.com/%s kbc_sapi_%s %s',
    Canaries::get('process.userinfo'),
    Canaries::get('process.path'),
    Canaries::get('process.token'),
    Canaries::get('process.plain'),
));

$handler = new StreamHandler('php://stderr');
$handler->setFormatter(new TraceContextFormatter(new JsonFormatter(includeStacktraces: true)));
Scenario::register();

// what the script sends on to the services it calls
$outgoing = [];
Globals::propagator()->inject($outgoing);
echo json_encode($outgoing), "\n";

try {
    (new Scenario(new Logger('app', [$handler], [new TraceContextProcessor()])))->run();
} catch (Throwable $e) {
    // as a script does that wants the error in its trace
    $span->recordException($e);

    throw $e;
}

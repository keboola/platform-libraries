<?php

declare(strict_types=1);

// The canary application on the command line. Arguments: "produce", which sends a message in a trace whose caller
// set a trace state; or the arguments of a console command, such as "messenger:consume". CANARY_APP holds the
// directory of the application.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use Keboola\OpenTelemetryBundle\Tests\Support\Canary\Canaries;
use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryKernel;
use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryMessage;
use OpenTelemetry\API\Globals;
use OpenTelemetry\Context\Context;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Component\Console\Input\ArgvInput;
use Symfony\Component\Messenger\MessageBusInterface;

$kernel = new CanaryKernel((string) getenv('CANARY_APP'));

/** @var list<string> $arguments */
$arguments = $_SERVER['argv'];
if (($arguments[1] ?? '') !== 'produce') {
    (new Application($kernel))->run(new ArgvInput($arguments));
    exit;
}

$kernel->boot();
$bus = $kernel->getContainer()->get('canary.bus');
assert($bus instanceof MessageBusInterface);
$caller = Globals::propagator()->extract([
    'traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
    'tracestate' => (string) getenv('CANARY_TRACE_STATE'),
]);
$span = Globals::tracerProvider()->getTracer('test')->spanBuilder('producer')->setParent($caller)->startSpan();
$scope = Context::storage()->attach($span->storeInContext($caller));
$bus->dispatch(new CanaryMessage(Canaries::get('message.body')));
$scope->detach();
$span->end();

<?php

declare(strict_types=1);

// A producer, a consumer, or both, of an application with Messenger. Argument: the autoloader.
// MESSENGER_ACTIONS: "produce", "consume" or both. MESSENGER_MESSAGES: the texts of the messages to send, the
// ones that start with "batch" go to the batch handler. MESSENGER_DSN, MESSENGER_SERIALIZER and MESSENGER_SETTINGS
// (JSON, the "messenger" settings of the package) configure the application. MESSENGER_BUS: set, the consumer
// runs with --bus.
require $argv[1];

use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Batched;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\MessengerKernel;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Ping;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Probe;
use OpenTelemetry\API\Globals;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\TracerProviderInterface;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\DependencyInjection\ContainerInterface;
use Symfony\Component\ErrorHandler\Debug;
use Symfony\Component\Filesystem\Filesystem;
use Symfony\Component\Messenger\MessageBusInterface;

// as in debug mode: every notice is thrown
Debug::enable();
if (getenv('MESSENGER_CONTRIB_CONSOLE') !== false) {
    require __DIR__ . '/contrib-console-hook.php';
}

$actions = explode(',', (string) getenv('MESSENGER_ACTIONS'));
$messages = array_filter(explode(',', (string) getenv('MESSENGER_MESSAGES')));
$directory = sys_get_temp_dir() . '/messenger-' . bin2hex(random_bytes(6));
(new Filesystem())->mkdir($directory);

/** @var array<string, bool> $settings */
$settings = (array) json_decode((string) getenv('MESSENGER_SETTINGS'), true);
$kernel = new MessengerKernel(
    $directory,
    (string) getenv('MESSENGER_DSN'),
    (string) getenv('MESSENGER_SERIALIZER'),
    $settings,
);
$kernel->boot();
$result = [];

if (in_array('produce', $actions, true)) {
    $services = $kernel->getContainer()->get('test.service_container');
    assert($services instanceof ContainerInterface);
    $bus = $services->get('messenger.default_bus');
    assert($bus instanceof MessageBusInterface);
    foreach ($messages as $text) {
        // each message is sent in a trace of its own, as by a request
        $span = Globals::tracerProvider()->getTracer('test')->spanBuilder('request ' . $text)->startSpan();
        $scope = Context::storage()->attach($span->storeInContext(Context::getCurrent()));
        $bus->dispatch(str_starts_with($text, 'batch') ? new Batched($text) : new Ping($text));
        $scope->detach();
        $span->end();
    }
    $tracerProvider = Globals::tracerProvider();
    assert($tracerProvider instanceof TracerProviderInterface);
    $tracerProvider->forceFlush();
}

if (in_array('consume', $actions, true)) {
    $application = new Application($kernel);
    $application->setAutoExit(false);
    $output = new BufferedOutput();
    $before = Context::storage()->scope();
    // a reset of the services empties the queues of the in-memory transport, so those workers run without it
    $isDatabase = str_starts_with((string) getenv('MESSENGER_DSN'), 'sqlite');
    $result['exitCode'] = $application->run(new ArrayInput(($isDatabase ? [] : ['--no-reset' => null]) + (
        // the worker dispatches through the bus that it names, and not through the routing bus
        getenv('MESSENGER_BUS') === false ? [] : ['--bus' => 'messenger.bus.default']
    ) + [
        'command' => 'messenger:consume',
        'receivers' => ['async', 'failed'],
        '--sleep' => '0.01',
        // only for a worker that the probe cannot stop
        '--time-limit' => '20',
    ]), $output);
    $result['scopeRestored'] = Context::storage()->scope() === $before;
    $result['output'] = $output->fetch();
    $probe = $kernel->getContainer()->get(Probe::class);
    assert($probe instanceof Probe);
    $result += get_object_vars($probe);
}

(new Filesystem())->remove($directory);
echo json_encode($result);

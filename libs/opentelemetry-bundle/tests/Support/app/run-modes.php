<?php

declare(strict_types=1);

// Traced work as the long and short running processes of a service run it. Arguments: the autoloader. TEST_MODE:
// `loop`, `consumer`, `cron` or `contrib`.
require $argv[1];

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Client;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Step;
use Keboola\OpenTelemetryBundle\Tracing\Spans;
use Keboola\OpenTelemetryBundle\UnitBoundary;
use OpenTelemetry\API\Globals;
use OpenTelemetry\Context\Context;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\EventListener\StopWorkerOnMessageLimitListener;
use Symfony\Component\Messenger\Handler\HandlersLocator;
use Symfony\Component\Messenger\MessageBus;
use Symfony\Component\Messenger\Middleware\HandleMessageMiddleware;
use Symfony\Component\Messenger\Transport\InMemory\InMemoryTransport;
use Symfony\Component\Messenger\Worker;
use Symfony\Contracts\HttpClient\HttpClientInterface;

Spans::traceMethod(
    Step::class,
    'traced',
    static function (mixed $object, array $params): array {
        assert(is_string($params[0]));

        return ['name' => 'traced step ' . $params[0]];
    },
);
$step = new Step();

switch (getenv('TEST_MODE')) {
    case 'loop':
        foreach (['first', 'second'] as $unit) {
            $boundary = UnitBoundary::begin();
            $baseline = Context::storage()->scope();
            $root = Globals::tracerProvider()->getTracer('test')->spanBuilder('unit ' . $unit)->startSpan();
            $scope = Context::storage()->attach($root->storeInContext(Context::getCurrent()));
            $step->marked($unit);
            $scope->detach();
            $root->end();
            if ($unit === 'first') {
                // a scope that other code forgot, which the end of the unit detaches
                Context::storage()->attach($root->storeInContext(Context::getCurrent()));
            }
            $boundary->end();
            echo json_encode(Context::storage()->scope() === $baseline), "\n";
        }
        break;

    case 'consumer':
        $transport = new InMemoryTransport();
        $transport->send(new Envelope(new stdClass()));
        $transport->send(new Envelope(new stdClass()));
        $unit = 0;
        $handler = static function (stdClass $message) use ($step, &$unit): void {
            $step->marked((string) ++$unit);
        };
        $bus = new MessageBus([new HandleMessageMiddleware(new HandlersLocator([stdClass::class => [$handler]]))]);
        $dispatcher = new EventDispatcher();
        $dispatcher->addSubscriber(new StopWorkerOnMessageLimitListener(2));
        (new Worker(['async' => $transport], $bus, $dispatcher))->run();
        break;

    case 'cron':
        $command = new Command('app:report');
        $command->setCode(static function () use ($step): int {
            $step->marked('cron');

            return 0;
        });
        $dispatcher = new EventDispatcher();
        $dispatcher->addSubscriber(new ConsoleTracer(Globals::tracerProvider()));
        $application = new Application();
        $application->setDispatcher($dispatcher);
        $application->setAutoExit(false);
        $application->addCommands([$command]);
        $application->run(new ArrayInput(['command' => 'app:report']), new NullOutput());
        break;

    case 'contrib':
        if (getenv('TEST_TRACE_METHOD') !== false) {
            Spans::traceMethod(
                getenv('TEST_TRACE_METHOD') === 'interface' ? HttpClientInterface::class : Client::class,
                'request',
                static fn(): array => ['name' => 'traced request'],
            );
        }
        // the package does not export a client span that no other span surrounds
        $unit = Globals::tracerProvider()->getTracer('test')->spanBuilder('unit')->startSpan();
        $unitScope = $unit->storeInContext(Context::getCurrent())->activate();
        try {
            (new Client())->request('GET', 'http://host.test/');
        } catch (RuntimeException $e) {
            echo $e->getMessage(), "\n";
        }
        $unitScope->detach();
        $unit->end();
        break;
}

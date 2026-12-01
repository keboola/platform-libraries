<?php

declare(strict_types=1);

// A worker of RoadRunner that runs as a console command of the application, with the console tracer.

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Tests\Support\Service\HttpWorkerRunner;
use OpenTelemetry\API\Globals;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\HttpKernel\HttpKernel;

require dirname(__DIR__, 3) . '/vendor/autoload.php';

/** @var Closure(): HttpKernel $kernelFactory */
$kernelFactory = require __DIR__ . '/kernel.php';
$kernel = $kernelFactory();

$dispatcher = new EventDispatcher();
$dispatcher->addSubscriber(new ConsoleTracer(Globals::tracerProvider()));
$command = new Command('app:rr-worker');
$command->setCode(static fn(): int => (new HttpWorkerRunner($kernel))->run());
$application = new Application();
$application->setDispatcher($dispatcher);
$application->addCommands([$command]);

// the standard output carries the protocol of RoadRunner
$application->run(new ArrayInput(['command' => 'app:rr-worker']), new NullOutput());

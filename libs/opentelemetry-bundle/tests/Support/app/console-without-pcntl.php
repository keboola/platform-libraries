<?php

declare(strict_types=1);

// Runs a console command with the console tracer, for a PHP without extensions. Arguments: the autoloader.
require $argv[1];

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use OpenTelemetry\API\Trace\NoopTracerProvider;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;

$command = new Command('app:report');
$command->setCode(static fn(): int => 0);
$dispatcher = new EventDispatcher();
$dispatcher->addSubscriber(new ConsoleTracer(new NoopTracerProvider()));
$application = new Application();
$application->setDispatcher($dispatcher);
$application->setAutoExit(false);
$application->addCommands([$command]);
$exitCode = $application->run(new ArrayInput(['command' => 'app:report']), new NullOutput());

echo json_encode(['pcntl' => defined('SIGINT'), 'exitCode' => $exitCode]);

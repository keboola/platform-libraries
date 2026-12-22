<?php

declare(strict_types=1);

// Boots an application of FrameworkBundle with a cold cache and runs the `list` command. Prints, as JSON, the exit
// code, whether the application has a router, and the warnings the package logged, each with the class of its
// exception. TEST_DIRECTORY holds the application, TEST_DEBUG (0 or 1) the debug mode, TEST_APPLICATION is
// `broken-router` or `no-router`. Arguments: the autoloader.
require $argv[1];

use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\LazyCommandKernel;
use Keboola\OpenTelemetryBundle\Tests\Support\Routing\BrokenRouterKernel;
use OpenTelemetry\API\Behavior\Internal\Logging;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;

$log = new ArrayLogWriter();
Logging::setLogWriter($log);

$directory = (string) getenv('TEST_DIRECTORY');
$kernel = getenv('TEST_APPLICATION') === 'no-router'
    // FrameworkBundle without a configured router
    ? new LazyCommandKernel($directory)
    : new BrokenRouterKernel($directory, getenv('TEST_DEBUG') === '1');

$application = new Application($kernel);
$application->setAutoExit(false);
$application->setCatchExceptions(false);
$exit = $application->run(new ArrayInput(['command' => 'list']), new BufferedOutput());

$warnings = [];
foreach ($log->records as $record) {
    if ($record['level'] === 'warning') {
        $exception = $record['exception'] ?? null;
        $warnings[] = [$record['message'], $exception instanceof Throwable ? $exception::class : null];
    }
}
echo json_encode(
    ['exit' => $exit, 'router' => $kernel->getContainer()->has('router'), 'warnings' => $warnings],
    JSON_THROW_ON_ERROR,
);

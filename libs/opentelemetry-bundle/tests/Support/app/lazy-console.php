<?php

declare(strict_types=1);

// Runs the commands that TEST_COMMANDS lists (separated by commas) in an application of FrameworkBundle, where
// Symfony registers them as lazy commands. Prints, as JSON, whether the loader gave a LazyCommand for each name, the
// exit code of each, and the names of the root spans of the package. Arguments: the autoloader.
require $argv[1];

use Keboola\OpenTelemetryBundle\Tests\Support\Console\LazyCommandKernel;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Component\Console\Command\LazyCommand;
use Symfony\Component\Console\CommandLoader\CommandLoaderInterface;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\Filesystem\Filesystem;

$recorder = new SpanRecorder();
$scope = Configurator::create()->withTracerProvider($recorder->tracerProvider())->activate();

$directory = sys_get_temp_dir() . '/' . uniqid('otel-bundle-lazy-', true);
(new Filesystem())->mkdir($directory);
$kernel = new LazyCommandKernel($directory);
$kernel->boot();
$loader = $kernel->getContainer()->get('console.command_loader');
assert($loader instanceof CommandLoaderInterface);

$application = new Application($kernel);
$application->setAutoExit(false);
$result = ['lazy' => [], 'exit' => []];
foreach (explode(',', (string) getenv('TEST_COMMANDS')) as $name) {
    $result['lazy'][$name] = $loader->get($name) instanceof LazyCommand;
    $result['exit'][$name] = $application->run(new ArrayInput(['command' => $name]), new BufferedOutput());
}
$result['roots'] = array_map(static fn(ImmutableSpan $span) => $span->getName(), $recorder->finishedSpans());

$kernel->shutdown();
$scope->detach();
(new Filesystem())->remove($directory);
echo json_encode($result, JSON_THROW_ON_ERROR);

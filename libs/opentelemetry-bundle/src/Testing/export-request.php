<?php

declare(strict_types=1);

use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\ExportTestLoggerPass;
use Symfony\Component\Dotenv\Dotenv;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpKernel\KernelEvents;
use Symfony\Component\HttpKernel\KernelInterface;
use Symfony\Component\HttpKernel\TerminableInterface;

// The request of TelemetryExportTestCase, run in the directory of the project. Arguments: the kernel class, the
// path, the traceparent, the file for the result, the message to log during the request and the bootstrap file, the
// last two empty for none.
$directory = (string) getcwd();
require $directory . '/vendor/autoload.php';
/** @var array{string, class-string<KernelInterface>, string, string, string, string, string} $argv */
[, $kernelClass, $path, $traceparent, $resultFile, $logMessage, $bootstrap] = $argv;

if (class_exists(Dotenv::class) && is_file($directory . '/.env')) {
    (new Dotenv())->usePutenv()->bootEnv($directory . '/.env');
}

if ($bootstrap !== '') {
    // a scope of its own: the file must not change the variables of this script
    (static function (string $file): void {
        require $file;
    })($bootstrap);
}

$kernel = new $kernelClass('test', (bool) ($_SERVER['APP_DEBUG'] ?? true));
$kernel->boot();

$container = $kernel->getContainer();
$services = $container;
$loggerId = ExportTestLoggerPass::SERVICE_ID;
// a cache that is older than the bundle has no such alias
if (!$container->has($loggerId) && $kernel->getEnvironment() === 'test'
    && $container->has('test.service_container')
) {
    /** @var Psr\Container\ContainerInterface $services */
    $services = $container->get('test.service_container');
    $loggerId = 'logger';
}
$canLog = $kernel->getEnvironment() === 'test' && $services->has($loggerId);
if ($logMessage !== '' && $canLog) {
    /** @var Symfony\Component\EventDispatcher\EventDispatcherInterface $dispatcher */
    $dispatcher = $container->get('event_dispatcher');
    $dispatcher->addListener(KernelEvents::RESPONSE, static function () use ($services, $loggerId, $logMessage): void {
        /** @var Psr\Log\LoggerInterface $logger */
        $logger = $services->get($loggerId);
        // the level that the fewest handlers leave out
        $logger->error($logMessage);
    });
}

$request = Request::create($path, 'GET', [], [], [], ['HTTP_TRACEPARENT' => $traceparent]);
$response = $kernel->handle($request);
$result = [
    'hasBundle' => isset($kernel->getBundles()['KeboolaOpenTelemetryBundle']),
    'environment' => $kernel->getEnvironment(),
    'canLog' => $canLog,
    'status' => $response->getStatusCode(),
    'body' => substr((string) $response->getContent(), 0, 1000),
];
if ($kernel instanceof TerminableInterface) {
    $kernel->terminate($request, $response);
}
file_put_contents($resultFile, json_encode($result, JSON_INVALID_UTF8_SUBSTITUTE | JSON_THROW_ON_ERROR));

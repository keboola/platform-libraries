<?php

declare(strict_types=1);

use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Symfony\Component\Dotenv\Dotenv;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpKernel\KernelEvents;
use Symfony\Component\HttpKernel\KernelInterface;
use Symfony\Component\HttpKernel\TerminableInterface;

// The request of TelemetryExportTestCase, run in the directory of the project. Arguments: the kernel class, the
// path, the traceparent, the file for the result and the message to log during the request, empty for none.
$directory = (string) getcwd();
require $directory . '/vendor/autoload.php';
/** @var array{string, class-string<KernelInterface>, string, string, string, string} $argv */
[, $kernelClass, $path, $traceparent, $resultFile, $logMessage] = $argv;

if (class_exists(Dotenv::class) && is_file($directory . '/.env')) {
    (new Dotenv())->usePutenv()->bootEnv($directory . '/.env');
}

$kernel = new $kernelClass('test', (bool) ($_SERVER['APP_DEBUG'] ?? true));
$kernel->boot();

$canLog = $kernel->getContainer()->has('test.service_container');
if ($canLog && $logMessage !== '') {
    /** @var Psr\Container\ContainerInterface $services */
    $services = $kernel->getContainer()->get('test.service_container');
    /** @var Symfony\Component\EventDispatcher\EventDispatcherInterface $dispatcher */
    $dispatcher = $services->get('event_dispatcher');
    $dispatcher->addListener(KernelEvents::RESPONSE, static function () use ($services, $logMessage): void {
        /** @var Psr\Log\LoggerInterface $logger */
        $logger = $services->get('logger');
        // the level that the fewest handlers leave out
        $logger->error($logMessage);
    });
}

$request = Request::create($path, 'GET', [], [], [], ['HTTP_TRACEPARENT' => $traceparent]);
$response = $kernel->handle($request);
$result = [
    'hasBundle' => array_filter(
        $kernel->getBundles(),
        static fn(object $bundle): bool => $bundle instanceof KeboolaOpenTelemetryBundle,
    ) !== [],
    'status' => $response->getStatusCode(),
    'body' => substr((string) $response->getContent(), 0, 1000),
    'canLog' => $canLog,
];
if ($kernel instanceof TerminableInterface) {
    $kernel->terminate($request, $response);
}
file_put_contents($resultFile, json_encode($result, JSON_INVALID_UTF8_SUBSTITUTE | JSON_THROW_ON_ERROR));

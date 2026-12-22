<?php

declare(strict_types=1);

// Sends one request through an application of FrameworkBundle and terminates it. Prints, as JSON, the name and
// `http.route` of the server span, the names of all spans, the `_route` that a late `kernel.terminate` listener saw,
// and the paths that the package wrote. TEST_DIRECTORY holds the application, TEST_METHOD and TEST_URL the request,
// TEST_DEBUG (0 or 1) the debug mode. Optional: TEST_ROUTE is a `_route` set by hand, TEST_LEGACY_PRIORITY adds a
// `kernel.terminate` listener that sets `_route` itself, TEST_CATCH=0 lets an exception leave the kernel. Arguments:
// the autoloader.
require $argv[1];

use Keboola\OpenTelemetryBundle\Tests\Support\Routing\RoutingTestController;
use Keboola\OpenTelemetryBundle\Tests\Support\Routing\RoutingTestKernel;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use Symfony\Component\EventDispatcher\EventDispatcherInterface;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpKernel\Event\TerminateEvent;
use Symfony\Component\HttpKernel\KernelEvents;

$recorder = new SpanRecorder();
$scope = Configurator::create()->withTracerProvider($recorder->tracerProvider())->activate();

$directory = (string) getenv('TEST_DIRECTORY');
$kernel = new RoutingTestKernel($directory, getenv('TEST_DEBUG') === '1');
$kernel->boot();
$file = $directory . '/cache/keboola_open_telemetry_route_paths.php';
$result = ['paths' => is_file($file) ? require $file : null];

$dispatcher = $kernel->getContainer()->get('event_dispatcher');
assert($dispatcher instanceof EventDispatcherInterface);
// a listener of the application that runs as late as it can without the lowest priority
$dispatcher->addListener(KernelEvents::TERMINATE, static function (TerminateEvent $event) use (&$result): void {
    $result['seen'] = $event->getRequest()->attributes->get('_route');
}, PHP_INT_MIN + 1);
$priority = getenv('TEST_LEGACY_PRIORITY');
if ($priority !== false) {
    $dispatcher->addListener(KernelEvents::TERMINATE, static function (TerminateEvent $event): void {
        $event->getRequest()->attributes->set('_route', '/legacy/{id}');
    }, (int) $priority);
}

$request = Request::create((string) getenv('TEST_URL'), (string) getenv('TEST_METHOD'));
$route = getenv('TEST_ROUTE');
if ($route !== false) {
    $request->attributes->set('_route', $route);
    $request->attributes->set('_controller', RoutingTestController::class . '::show');
}

try {
    $kernel->terminate($request, $kernel->handle($request, catch: getenv('TEST_CATCH') !== '0'));
} catch (RuntimeException $e) {
    $result['thrown'] = $e->getMessage();
}

$spans = $recorder->finishedSpans();
$server = array_values(array_filter(
    $spans,
    static fn(ImmutableSpan $span): bool => $span->getKind() === SpanKind::KIND_SERVER,
));
$result['name'] = $server[0]->getName();
$result['route'] = $server[0]->getAttributes()->get('http.route');
$result['spans'] = array_map(static fn(ImmutableSpan $span): string => $span->getName(), $spans);

$kernel->shutdown();
$scope->detach();
echo json_encode($result, JSON_THROW_ON_ERROR);

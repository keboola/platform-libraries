<?php

declare(strict_types=1);

// Requests that a kernel serves one after the other in one process, as a long running worker does, or as a web
// server does with TEST_REQUEST_URI, which it puts in $_SERVER before PHP loads Composer. TEST_PATHS lists the paths.
// The controller of a path in TEST_THROW throws, and its runner does not terminate the kernel. A controller makes a
// sub-request to TEST_SUB. A terminate listener makes a span. Arguments: the autoloader. Prints the class of the
// tracer provider. TEST_KERNEL=framework serves the requests through a Symfony application kernel, and TEST_AFTER=1
// makes a span after the last request.
if (getenv('TEST_REQUEST_URI') !== false) {
    $_SERVER['REQUEST_URI'] = getenv('TEST_REQUEST_URI');
}
require $argv[1];

use Keboola\OpenTelemetryBundle\Tests\Support\Service\FrameworkKernel;
use Keboola\OpenTelemetryBundle\Tests\Support\Service\OuterKernel;
use OpenTelemetry\API\Globals;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\RequestStack;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Controller\ControllerResolver;
use Symfony\Component\HttpKernel\Event\TerminateEvent;
use Symfony\Component\HttpKernel\HttpKernel;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\HttpKernel\KernelEvents;

$span = static function (string $name): void {
    Globals::tracerProvider()->getTracer('test')->spanBuilder($name ?: 'unnamed')->startSpan()->end();
};
$dispatcher = new EventDispatcher();
$dispatcher->addListener(KernelEvents::TERMINATE, static function (TerminateEvent $event) use ($span): void {
    $span('terminate of ' . $event->getRequest()->getPathInfo());
});
$kernel = getenv('TEST_KERNEL') === 'framework'
    ? new FrameworkKernel('test', true)
    : new OuterKernel(new HttpKernel($dispatcher, new ControllerResolver(), new RequestStack()));
$throwing = explode(',', (string) getenv('TEST_THROW'));

foreach (explode(',', (string) getenv('TEST_PATHS')) as $path) {
    $request = Request::create($path);
    $request->attributes->set(
        '_controller',
        static function () use ($path, $span, $kernel, $throwing): Response {
            $span('work of ' . $path);
            if (in_array($path, $throwing, true)) {
                throw new RuntimeException('controller failed');
            }
            if (getenv('TEST_SUB') !== false) {
                $sub = Request::create((string) getenv('TEST_SUB'));
                $sub->attributes->set('_controller', static function () use ($sub, $span): Response {
                    $span('work of sub-request ' . $sub->getPathInfo());

                    return new Response('sub');
                });
                $kernel->handle($sub, HttpKernelInterface::SUB_REQUEST);
            }

            return new Response('ok');
        },
    );
    try {
        $response = $kernel->handle($request, HttpKernelInterface::MAIN_REQUEST, !in_array($path, $throwing, true));
    } catch (RuntimeException) {
        continue;
    }
    $kernel->terminate($request, $response);
}

if (getenv('TEST_AFTER') === '1') {
    $span('after the requests');
}

echo json_encode(['tracerProvider' => Globals::tracerProvider()::class], JSON_THROW_ON_ERROR);

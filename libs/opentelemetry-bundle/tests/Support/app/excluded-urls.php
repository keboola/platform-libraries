<?php

declare(strict_types=1);

// Requests that a kernel serves one after the other in one process, as a long running worker does, or as a web
// server does with TEST_REQUEST_URI, which it puts in $_SERVER before PHP loads Composer. TEST_PATHS lists the paths.
// Arguments: the autoloader. Prints the class of the tracer provider.
if (getenv('TEST_REQUEST_URI') !== false) {
    $_SERVER['REQUEST_URI'] = getenv('TEST_REQUEST_URI');
}
require $argv[1];

use Keboola\OpenTelemetryBundle\Tests\Support\Service\OuterKernel;
use OpenTelemetry\API\Globals;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\RequestStack;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Controller\ControllerResolver;
use Symfony\Component\HttpKernel\HttpKernel;

$kernel = new OuterKernel(new HttpKernel(new EventDispatcher(), new ControllerResolver(), new RequestStack()));

foreach (explode(',', (string) getenv('TEST_PATHS')) as $path) {
    $request = Request::create($path);
    $request->attributes->set('_controller', static function () use ($path): Response {
        Globals::tracerProvider()->getTracer('test')->spanBuilder('work of ' . $path)->startSpan()->end();

        return new Response('ok');
    });
    $response = $kernel->handle($request);
    $kernel->terminate($request, $response);
}

echo json_encode(['tracerProvider' => Globals::tracerProvider()::class], JSON_THROW_ON_ERROR);

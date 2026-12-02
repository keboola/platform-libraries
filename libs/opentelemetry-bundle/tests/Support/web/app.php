<?php

declare(strict_types=1);

// A Symfony HttpKernel application without a framework bundle, so auto-symfony makes the server span. The path
// says what the request does.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Command;
use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\API\Common\Time\ClockInterface;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\SDK\Trace\TracerProvider;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\HttpFoundation\JsonResponse;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\RequestStack;
use Symfony\Component\HttpKernel\Controller\ArgumentResolver;
use Symfony\Component\HttpKernel\Controller\ControllerResolver;
use Symfony\Component\HttpKernel\HttpKernel;

$request = Request::createFromGlobals();
$clock = new class implements ClockInterface {
    public int $now = 1_800_000_000 * ClockInterface::NANOS_PER_SECOND;

    public function now(): int
    {
        return $this->now;
    }
};
// before the first span: the span processor takes the clock when the SDK builds it
if ($request->getPathInfo() === '/many') {
    Clock::setDefault($clock);
}

$request->attributes->set('_route', $request->getPathInfo());
$request->attributes->set('_controller', static function (Request $request) use ($clock): JsonResponse {
    $tracer = Globals::tracerProvider()->getTracer('test');
    $result = [
        'pid' => getmypid(),
        'thread' => (int) basename((string) readlink('/proc/thread-self')),
        'sapi' => PHP_SAPI,
        'apcu' => function_exists('apcu_enabled') && apcu_enabled(),
    ];
    $collectorRequests = static fn(): int => count(glob(getenv('COLLECTOR_DIRECTORY') . '/*') ?: []);

    switch ($request->getPathInfo()) {
        case '/many':
            // more spans than the default batch of the SDK, over more time than its default delay
            for ($i = 0; $i < 600; $i++) {
                $tracer->spanBuilder('work')->startSpan()->end();
                $clock->now += ClockInterface::NANOS_PER_SECOND / 10;
            }
            $result['requestsDuringWork'] = $collectorRequests();
            break;
        case '/fatal':
            $scope = $tracer->spanBuilder('work')->startSpan()->activate();
            ini_set('memory_limit', '32M');
            $result['text'] = str_repeat('x', 64 * 1024 * 1024);
            break;
        case '/leak':
            $scope = $tracer->spanBuilder('leaked')->startSpan()->activate();
            break;
        case '/slow':
            touch((string) getenv('TEST_MARKER'));
            for ($end = hrtime(true) + 1_500_000_000; hrtime(true) < $end;) {
                usleep(10_000);
            }
            $tracer->spanBuilder('work')->startSpan()->end();
            break;
        case '/with-span':
            $before = Span::getCurrent();
            try {
                (new Command())->marked('throw');
            } catch (RuntimeException) {
            }
            $result['spanLeft'] = Span::getCurrent() !== $before;
            $result['handlers'] = [
                ini_get('opentelemetry.attr_pre_handler_function'),
                ini_get('opentelemetry.attr_post_handler_function'),
            ];
            break;
        default:
            $tracer->spanBuilder('work')->startSpan()->end();
    }

    $result['traceId'] = Span::getCurrent()->getContext()->getTraceId();
    $result['tracerProvider'] = Globals::tracerProvider()::class;
    $result['sdkTracerProviderLoaded'] = class_exists(TracerProvider::class, false);

    return new JsonResponse($result);
});

$kernel = new HttpKernel(new EventDispatcher(), new ControllerResolver(), new RequestStack(), new ArgumentResolver());
$response = $kernel->handle($request);
if ($request->query->has('content-length')) {
    $response->headers->set('Content-Length', (string) strlen((string) $response->getContent()));
}
// as the response listener of FrameworkBundle does
$response->prepare($request);
$response->send();
$kernel->terminate($request, $response);

<?php

declare(strict_types=1);

// The kernel of the application that RoadRunner serves, as a factory.

use Keboola\OpenTelemetryBundle\Tests\Support\Service\OuterKernel;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Command;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Step;
use Keboola\OpenTelemetryBundle\Tracing\Spans;
use OpenTelemetry\API\Globals;
use OpenTelemetry\Context\Context;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\HttpFoundation\JsonResponse;
use Symfony\Component\HttpFoundation\RequestStack;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Controller\ControllerResolver;
use Symfony\Component\HttpKernel\Event\ExceptionEvent;
use Symfony\Component\HttpKernel\Event\RequestEvent;
use Symfony\Component\HttpKernel\Event\TerminateEvent;
use Symfony\Component\HttpKernel\HttpKernel;
use Symfony\Component\HttpKernel\KernelEvents;

return static function (): OuterKernel {
    // while the application starts, as a service registers it
    Spans::traceMethod(
        Step::class,
        'traced',
        static fn(): array => ['name' => 'traced step'],
    );

    $span = static function (string $name): void {
        Globals::tracerProvider()->getTracer('test')->spanBuilder($name ?: 'unnamed')->startSpan()->end();
    };

    $controller = static function (string $route) use ($span): Response {
        $result = ['pid' => getmypid()];
        switch ($route) {
            case 'failure':
            case 'handled-failure':
                $span('work of ' . $route);
                throw new RuntimeException('controller failed');
            case 'fatal':
                $span('work of fatal');
                ini_set('memory_limit', (string) (memory_get_usage(true) + 8 * 1024 * 1024));
                $result['allocated'] = strlen(str_repeat('x', 64 * 1024 * 1024));
                break;
            case 'slow':
                sleep(1);
                break;
            case 'traced':
                (new Step())->marked('request');
                break;
            case 'traced-leak':
                // leaks a scope and throws
                (new Command())->marked('leak and throw');
                break;
            case 'scopes':
                // how many scopes are attached while the controller runs
                $scope = Context::storage()->scope();
                for ($result['scopes'] = 0; is_object($scope); $result['scopes']++) {
                    $scope = (new ReflectionProperty($scope, 'previous'))->getValue($scope);
                }
                break;
            case 'long':
                // longer than the batch delay of the SDK, with more spans than its batch
                for ($i = 0; $i < 600; $i++) {
                    $span('step');
                    usleep(9_000);
                }
                $result['exportsDuringRequest'] = count(glob(getenv('COLLECTOR_DIRECTORY') . '/*') ?: []);
                break;
            default:
                $span('work of ' . $route);
        }

        return new JsonResponse($result);
    };

    $dispatcher = new EventDispatcher();
    $dispatcher->addListener(KernelEvents::REQUEST, static function (RequestEvent $event) use ($controller): void {
        $route = trim($event->getRequest()->getPathInfo(), '/');
        $event->getRequest()->attributes->set('_route', $route);
        $event->getRequest()->attributes->set('_controller', static fn(): Response => $controller($route));
    });
    $dispatcher->addListener(KernelEvents::EXCEPTION, static function (ExceptionEvent $event): void {
        if ($event->getRequest()->attributes->get('_route') === 'handled-failure') {
            $event->setResponse(new JsonResponse(['error' => 'handled'], 500));
        }
    });
    $dispatcher->addListener(KernelEvents::TERMINATE, static function (TerminateEvent $event): void {
        if ($event->getRequest()->attributes->get('_route') === 'slow-terminate') {
            // work after the response
            sleep(2);
        }
        if ($event->getRequest()->attributes->get('_route') === 'terminate-failure') {
            throw new RuntimeException('terminate listener failed');
        }
    });

    return new OuterKernel(new HttpKernel($dispatcher, new ControllerResolver(), new RequestStack()));
};

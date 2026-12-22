<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tracing\RoutePathListener;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\Config\Resource\FileResource;
use Symfony\Component\Filesystem\Filesystem;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Event\TerminateEvent;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\Routing\Route;
use Symfony\Component\Routing\RouteCollection;
use Symfony\Component\Routing\RouterInterface;

class RoutePathListenerTest extends TestCase
{
    private string $workDir;
    private TracerProvider $tracerProvider;

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-routes-', true);
        (new Filesystem())->mkdir($this->workDir);
        $this->tracerProvider = new TracerProvider();
    }

    protected function tearDown(): void
    {
        Logging::reset();
        (new Filesystem())->remove($this->workDir);

        parent::tearDown();
    }

    public function testDoesNotLoadTheRoutesAgainOnceThePathsAreWritten(): void
    {
        $router = $this->router('/apps/{appId}');
        (new RoutePathListener(fn() => $router, $this->workDir, false))->warmUp($this->workDir);
        $event = $this->terminateEvent('app_show');

        (new RoutePathListener(fn() => $router, $this->workDir, false))->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
    }

    public function testARequestOutsideDebugNeverLoadsTheRoutes(): void
    {
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::never())->method('getRouteCollection');
        $event = $this->terminateEvent('app_show');

        (new RoutePathListener(fn() => $router, $this->workDir, false))->onTerminate($event);

        self::assertSame('app_show', $event->getRequest()->attributes->get('_route'));
    }

    public function testWritesThePathsInDebugWhenTheyAreMissing(): void
    {
        $event = $this->terminateEvent('app_show');

        (new RoutePathListener(fn() => $this->router('/apps/{appId}'), $this->workDir, true))->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
        self::assertFileExists($this->workDir . '/keboola_open_telemetry_route_paths.php');
    }

    public function testReadsTheChangedRoutesInDebug(): void
    {
        $definition = $this->workDir . '/routes';
        file_put_contents($definition, '');
        $resource = new FileResource($definition);
        (new RoutePathListener(fn() => $this->router('/old/{appId}', $resource), $this->workDir, true))
            ->warmUp($this->workDir);
        touch($definition, time() + 10);
        $event = $this->terminateEvent('app_show');

        $router = $this->router('/apps/{appId}', $resource);
        (new RoutePathListener(fn() => $router, $this->workDir, true))->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
    }

    public function testReadsThePathsOnceInAProcess(): void
    {
        $listener = new RoutePathListener(fn() => $this->router('/apps/{appId}'), $this->workDir, false);
        $listener->warmUp($this->workDir);
        $listener->onTerminate($this->terminateEvent('app_show'));
        (new Filesystem())->remove($this->workDir . '/keboola_open_telemetry_route_paths.php');

        $event = $this->terminateEvent('app_show');
        $listener->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
    }

    // a long-running worker can serve a request while the cache is being warmed
    public function testReadsThePathsThatAreWrittenAfterARequest(): void
    {
        $listener = new RoutePathListener(fn() => $this->router('/never/read'), $this->workDir, false);
        $listener->onTerminate($this->terminateEvent('app_show'));
        (new RoutePathListener(fn() => $this->router('/apps/{appId}'), $this->workDir, false))->warmUp($this->workDir);

        $event = $this->terminateEvent('app_show');
        $listener->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
    }

    public function testTheWarmerReplacesAnOlderFile(): void
    {
        (new RoutePathListener(fn() => $this->router('/old/{appId}'), $this->workDir, false))->warmUp($this->workDir);
        (new RoutePathListener(fn() => $this->router('/apps/{appId}'), $this->workDir, false))->warmUp($this->workDir);
        $event = $this->terminateEvent('app_show');

        (new RoutePathListener(fn() => $this->router('/never/read'), $this->workDir, false))->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
    }

    public function testLeavesTheRequestWhenNoSpanIsRecorded(): void
    {
        // with the file written, so that only the guard can keep the name
        (new RoutePathListener(fn() => $this->router('/apps/{appId}'), $this->workDir, false))->warmUp($this->workDir);
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::never())->method('getRouteCollection');
        $span = $this->createMock(SpanInterface::class);
        $span->expects(self::once())->method('isRecording')->willReturn(false);
        $event = $this->terminateEvent('app_show');
        $event->getRequest()->attributes->set(SpanInterface::class, $span);

        (new RoutePathListener(fn() => $router, $this->workDir, false))->onTerminate($event);

        self::assertSame('app_show', $event->getRequest()->attributes->get('_route'));
    }

    public function testLeavesTheRequestWithoutARouter(): void
    {
        $listener = new RoutePathListener(fn() => null, $this->workDir, false);
        $event = $this->terminateEvent('app_show');

        $listener->warmUp($this->workDir);
        $listener->onTerminate($event);

        self::assertSame('app_show', $event->getRequest()->attributes->get('_route'));
        self::assertFileDoesNotExist($this->workDir . '/keboola_open_telemetry_route_paths.php');
    }

    public function testDoesNotFailTheTerminationWhenTheRoutesCannotBeLoaded(): void
    {
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);
        $event = $this->terminateEvent('app_show');

        // in debug, where a request writes the file
        (new RoutePathListener(fn() => $this->brokenRouter(), $this->workDir, true))->onTerminate($event);

        self::assertSame('app_show', $event->getRequest()->attributes->get('_route'));
        self::assertSame(['warning'], array_column($log->records, 'level'));
    }

    // Symfony runs the warmer at the first boot, also of a console command that needs no route
    public function testDoesNotFailTheBootWhenTheRoutesCannotBeLoaded(): void
    {
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);

        (new RoutePathListener(fn() => $this->brokenRouter(), $this->workDir, false))->warmUp($this->workDir);

        self::assertSame(['warning'], array_column($log->records, 'level'));
        self::assertInstanceOf(RuntimeException::class, $log->records[0]['exception']);
    }

    private function router(string $path, ?FileResource $resource = null): RouterInterface
    {
        $routes = new RouteCollection();
        $routes->add('app_show', new Route($path));
        if ($resource !== null) {
            $routes->addResource($resource);
        }
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::atMost(1))->method('getRouteCollection')->willReturn($routes);

        return $router;
    }

    private function brokenRouter(): RouterInterface
    {
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::once())->method('getRouteCollection')
            ->willThrowException(new RuntimeException('no routes'));

        return $router;
    }

    private function terminateEvent(string $route): TerminateEvent
    {
        $request = Request::create('/apps/123');
        $request->attributes->set('_route', $route);
        $request->attributes->set(
            SpanInterface::class,
            $this->tracerProvider->getTracer('test')->spanBuilder('GET')->startSpan(),
        );

        return new TerminateEvent($this->createMock(HttpKernelInterface::class), $request, new Response());
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use ArrayObject;
use Generator;
use Keboola\OpenTelemetryBundle\Tracing\RoutePathListener;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\EventDispatcher\EventDispatcherInterface;
use Symfony\Component\Filesystem\Filesystem;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Event\TerminateEvent;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\HttpKernel\KernelEvents;
use Symfony\Component\Routing\Route;
use Symfony\Component\Routing\RouteCollection;
use Symfony\Component\Routing\RouterInterface;

class RoutePathListenerTest extends TestCase
{
    private string $workDir;
    /** @var ArrayObject<int, ImmutableSpan> */
    private ArrayObject $spans;
    private TracerProvider $tracerProvider;
    private ScopeInterface $scope;
    private ?RoutingTestKernel $kernel = null;

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-routes-', true);
        (new Filesystem())->mkdir($this->workDir);

        $this->spans = new ArrayObject();
        $this->tracerProvider = new TracerProvider(new SimpleSpanProcessor(new InMemoryExporter($this->spans)));
        $this->scope = Configurator::create()->withTracerProvider($this->tracerProvider)->activate();
    }

    protected function tearDown(): void
    {
        $this->kernel?->shutdown();
        // FrameworkBundle registers an exception handler when it boots and leaves it
        restore_exception_handler();
        $this->scope->detach();
        (new Filesystem())->remove($this->workDir);

        parent::tearDown();
    }

    public static function requestProvider(): Generator
    {
        yield 'placeholder' => ['GET', '/apps/123', 'GET /apps/{appId}', '/apps/{appId}'];
        yield 'trailing slash' => ['GET', '/repos/abc/', 'GET /repos/{name}/', '/repos/{name}/'];
        yield 'inline requirement' => ['GET', '/items/42', 'GET /items/{id}', '/items/{id}'];
        yield 'optional part left out' => ['GET', '/blog', 'GET /blog/{page}', '/blog/{page}'];
        yield 'optional part given' => ['GET', '/blog/7', 'GET /blog/{page}', '/blog/{page}'];
        yield 'container parameter in the path' => ['GET', '/api/things', 'GET /api/things', '/api/things'];
        yield 'localized route, en' => ['GET', '/en/article/7', 'GET /en/article/{id}', '/en/article/{id}'];
        yield 'localized route, cs' => ['GET', '/cs/clanek/7', 'GET /cs/clanek/{id}', '/cs/clanek/{id}'];
        yield 'second path of a list' => ['GET', '/documents/7', 'GET /documents/{id}', '/documents/{id}'];
        yield 'unknown URL' =>['GET', '/nothing/here/123', 'GET', null];
        yield 'method not allowed' => ['POST', '/apps/123', 'POST', null];
        yield 'controller that throws' => ['GET', '/failures/9', 'GET /failures/{id}', '/failures/{id}'];
    }

    #[DataProvider('requestProvider')]
    public function testNamesTheServerSpanByThePathOfTheRoute(
        string $method,
        string $url,
        string $name,
        ?string $route,
    ): void {
        $this->serve(Request::create($url, $method));

        $span = $this->serverSpan();
        self::assertSame($name, $span->getName());
        self::assertSame($route, $span->getAttributes()->get('http.route'));
    }

    public function testASubRequestKeepsItsNameAndTheServerSpanGetsThePath(): void
    {
        $this->serve(Request::create('/parents/1'));

        self::assertSame('GET /parents/{id}', $this->serverSpan()->getName());
        self::assertContains(
            'GET ' . RoutingTestController::class . '::show',
            array_map(static fn(ImmutableSpan $span): string => $span->getName(), $this->spans->getArrayCopy()),
        );
    }

    public function testKeepsARouteNameThatTheRouterDoesNotKnow(): void
    {
        $request = Request::create('/anything');
        $request->attributes->set('_route', 'set_by_hand');
        $request->attributes->set('_controller', RoutingTestController::class . '::show');

        $this->serve($request);

        self::assertSame('GET set_by_hand', $this->serverSpan()->getName());
    }

    public static function applicationListenerProvider(): Generator
    {
        // the order of two listeners with the same priority is the order of their registration
        yield 'before the listener of the package' => [PHP_INT_MIN + 1];
        yield 'after the listener of the package' => [PHP_INT_MIN];
    }

    #[DataProvider('applicationListenerProvider')]
    public function testAPathThatTheApplicationSetsItselfStays(int $priority): void
    {
        $kernel = $this->boot();
        $dispatcher = $kernel->getContainer()->get('event_dispatcher');
        self::assertInstanceOf(EventDispatcherInterface::class, $dispatcher);
        $dispatcher->addListener(KernelEvents::TERMINATE, static function (TerminateEvent $event): void {
            $event->getRequest()->attributes->set('_route', '/legacy/{id}');
        }, $priority);

        $request = Request::create('/apps/123');
        $kernel->terminate($request, $kernel->handle($request));

        self::assertSame('GET /legacy/{id}', $this->serverSpan()->getName());
        self::assertSame('/legacy/{id}', $this->serverSpan()->getAttributes()->get('http.route'));
    }

    public function testKeepsTheNameOfTheMethodWhenTheExceptionLeavesTheKernel(): void
    {
        $kernel = $this->boot();
        try {
            $kernel->handle(Request::create('/failures/9'), catch: false);
            self::fail('The exception has to leave the kernel');
        } catch (RuntimeException) {
        }

        self::assertSame('GET', $this->serverSpan()->getName());
    }

    public function testWritesThePathsWhenTheContainerIsBuilt(): void
    {
        $this->boot();

        $file = $this->workDir . '/cache/keboola_open_telemetry_route_paths.php';
        self::assertFileExists($file);
        /** @var array<string, string> $paths */
        $paths = require $file;
        self::assertSame('/apps/{appId}', $paths['app_show']);
    }

    public function testNamesTheSpanWithoutDebugToo(): void
    {
        $this->serve(Request::create('/apps/123'), debug: false);

        self::assertSame('GET /apps/{appId}', $this->serverSpan()->getName());
    }

    public function testDoesNotLoadTheRoutesAgainOnceThePathsAreWritten(): void
    {
        $routes = new RouteCollection();
        $routes->add('app_show', new Route('/apps/{appId}'));
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::once())->method('getRouteCollection')->willReturn($routes);

        (new RoutePathListener($router, $this->workDir, false))->warmUp($this->workDir);
        $listener = new RoutePathListener($router, $this->workDir, false);
        $event = $this->terminateEvent('app_show');
        $listener->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
    }

    public function testARequestOutsideDebugNeverLoadsTheRoutes(): void
    {
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::never())->method('getRouteCollection');
        $event = $this->terminateEvent('app_show');

        (new RoutePathListener($router, $this->workDir, false))->onTerminate($event);

        self::assertSame('app_show', $event->getRequest()->attributes->get('_route'));
    }

    public function testWritesThePathsInDebugWhenTheyAreMissing(): void
    {
        $event = $this->terminateEvent('app_show');

        (new RoutePathListener($this->router('/apps/{appId}'), $this->workDir, true))->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
        self::assertFileExists($this->workDir . '/keboola_open_telemetry_route_paths.php');
    }

    public function testReadsThePathsOnceInAProcess(): void
    {
        $listener = new RoutePathListener($this->router('/apps/{appId}'), $this->workDir, false);
        $listener->warmUp($this->workDir);
        $listener->onTerminate($this->terminateEvent('app_show'));
        (new Filesystem())->remove($this->workDir . '/keboola_open_telemetry_route_paths.php');

        $event = $this->terminateEvent('app_show');
        $listener->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
    }

    public function testTheWarmerReplacesAnOlderFile(): void
    {
        (new RoutePathListener($this->router('/old/{appId}'), $this->workDir, false))->warmUp($this->workDir);
        (new RoutePathListener($this->router('/apps/{appId}'), $this->workDir, false))->warmUp($this->workDir);
        $event = $this->terminateEvent('app_show');

        (new RoutePathListener($this->router('/never/read'), $this->workDir, false))->onTerminate($event);

        self::assertSame('/apps/{appId}', $event->getRequest()->attributes->get('_route'));
    }

    private function router(string $path): RouterInterface
    {
        $routes = new RouteCollection();
        $routes->add('app_show', new Route($path));
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::atMost(1))->method('getRouteCollection')->willReturn($routes);

        return $router;
    }

    public function testLeavesTheRequestWhenNoSpanIsRecorded(): void
    {
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::never())->method('getRouteCollection');
        $span = $this->createMock(SpanInterface::class);
        $span->expects(self::once())->method('isRecording')->willReturn(false);
        $event = $this->terminateEvent('app_show');
        $event->getRequest()->attributes->set(SpanInterface::class, $span);

        (new RoutePathListener($router, $this->workDir, false))->onTerminate($event);

        self::assertSame('app_show', $event->getRequest()->attributes->get('_route'));
    }

    public function testLeavesTheRequestWithoutARouter(): void
    {
        $listener = new RoutePathListener(null, $this->workDir, false);
        $event = $this->terminateEvent('app_show');

        $listener->warmUp($this->workDir);
        $listener->onTerminate($event);

        self::assertSame('app_show', $event->getRequest()->attributes->get('_route'));
        self::assertFileDoesNotExist($this->workDir . '/keboola_open_telemetry_route_paths.php');
    }

    public function testDoesNotFailTheTerminationWhenTheRoutesCannotBeLoaded(): void
    {
        $router = $this->createMock(RouterInterface::class);
        $router->expects(self::once())->method('getRouteCollection')
            ->willThrowException(new RuntimeException('no routes'));
        $event = $this->terminateEvent('app_show');

        // in debug, where a request writes the file
        (new RoutePathListener($router, $this->workDir, true))->onTerminate($event);

        self::assertSame('app_show', $event->getRequest()->attributes->get('_route'));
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

    private function boot(bool $debug = true): RoutingTestKernel
    {
        $this->kernel = new RoutingTestKernel($this->workDir, $debug);
        $this->kernel->boot();

        return $this->kernel;
    }

    private function serve(Request $request, bool $debug = true): void
    {
        $kernel = $this->boot($debug);
        $response = $kernel->handle($request);
        $kernel->terminate($request, $response);
    }

    private function serverSpan(): ImmutableSpan
    {
        foreach ($this->spans as $span) {
            if ($span->getKind() === SpanKind::KIND_SERVER) {
                return $span;
            }
        }
        self::fail('No server span');
    }
}

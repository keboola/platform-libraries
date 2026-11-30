<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\RoadRunner;

use ArrayObject;
use Generator;
use Keboola\OpenTelemetryBundle\RoadRunner\Runner;
use Nyholm\Psr7\ServerRequest;
use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\NoopTracerProvider;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextStorageScopeInterface;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use OpenTelemetry\SDK\Trace\Sampler\AlwaysOnSampler;
use OpenTelemetry\SDK\Trace\Sampler\ParentBased;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\BatchSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use RuntimeException;
use Spiral\RoadRunner\Http\PSR7WorkerInterface;
use Spiral\RoadRunner\WorkerInterface;
use Symfony\Bridge\PsrHttpMessage\Factory\HttpFoundationFactory;
use Symfony\Bridge\PsrHttpMessage\Factory\PsrHttpFactory;
use Symfony\Bridge\PsrHttpMessage\HttpFoundationFactoryInterface;
use Symfony\Bridge\PsrHttpMessage\HttpMessageFactoryInterface;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\RequestStack;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Controller\ControllerResolver;
use Symfony\Component\HttpKernel\Event\RequestEvent;
use Symfony\Component\HttpKernel\HttpKernel;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\HttpKernel\KernelEvents;

/**
 * Runs the Runner with a real kernel and the real Symfony instrumentation. Only the connection to RoadRunner is
 * replaced.
 */
class RunnerTest extends TestCase
{
    private const UNSAMPLED_TRACE = '0af7651916cd43dd8448eb211c80319c';

    /** @var ArrayObject<int, ImmutableSpan> */
    private ArrayObject $exported;
    private EventDispatcher $dispatcher;
    private ?ScopeInterface $configuration = null;
    private ?ContextStorageScopeInterface $configurationScope = null;
    /** @var list<int> the status of every response that was sent */
    private array $responses = [];
    /** @var list<string> the errors reported to RoadRunner */
    private array $errors = [];
    /** @var list<array{scope: bool, exported: list<string>}> the state each time the worker asked for a request */
    private array $waits = [];

    protected function setUp(): void
    {
        parent::setUp();
        $this->exported = new ArrayObject();
        $this->dispatcher = new EventDispatcher();
        $this->dispatcher->addListener(KernelEvents::REQUEST, static function (RequestEvent $event): void {
            $path = $event->getRequest()->getPathInfo();
            $event->getRequest()->attributes->set('_route', ltrim($path, '/'));
            $event->getRequest()->attributes->set('_controller', static function () use ($path): Response {
                if ($path === '/throws') {
                    throw new RuntimeException('controller failed');
                }

                return new Response('ok');
            });
        });
        $this->useTracerProvider($this->batchingProvider());
    }

    protected function tearDown(): void
    {
        if ($this->configuration !== null) {
            // what a failing test left above the configuration goes first
            while (($scope = Context::storage()->scope()) !== null && $scope !== $this->configurationScope) {
                $scope->detach();
            }
            $this->configuration->detach();
            $this->configuration = null;
        }
        parent::tearDown();
    }

    public function testServesRequestsAndExportsEachOneBeforeTheNextOneArrives(): void
    {
        $exitCode = $this->serve([$this->request('/first'), $this->request('/second')]);

        self::assertSame(0, $exitCode);
        self::assertSame([200, 200], $this->responses);
        self::assertSame(
            [[], ['GET first'], ['GET first', 'GET second']],
            array_column($this->waits, 'exported'),
        );
        $this->assertEveryRequestStartedWithoutAScope();
    }

    public function testASpanEndedByAListenerOfKernelTerminateIsExportedWithItsRequest(): void
    {
        $this->dispatcher->addListener(KernelEvents::TERMINATE, static function (): void {
            Globals::tracerProvider()->getTracer('test')->spanBuilder('late')->startSpan()->end();
        });

        $this->serve([$this->request('/first')]);

        self::assertSame(['late', 'GET first'], $this->waits[1]['exported']);
    }

    public function testLeavesNoScopeBehindWithoutAnSdk(): void
    {
        $this->useTracerProvider(new NoopTracerProvider());

        $this->serve([$this->request('/first'), $this->request('/second'), $this->request('/third')]);

        self::assertSame([200, 200, 200], $this->responses);
        $this->assertEveryRequestStartedWithoutAScope();
    }

    public function testAnUnsampledRequestDoesNotBecomeTheParentOfTheNextOne(): void
    {
        $this->useTracerProvider($this->batchingProvider(new ParentBased(new AlwaysOnSampler())));

        $this->serve([
            $this->request('/unsampled', ['traceparent' => '00-' . self::UNSAMPLED_TRACE . '-b7ad6b7169203331-00']),
            $this->request('/next'),
        ]);

        $this->assertEveryRequestStartedWithoutAScope();
        self::assertSame(['GET next'], $this->exportedNames());
        $this->assertIsARootOfItsOwnTrace($this->exportedSpan(0));
    }

    public static function failureProvider(): Generator
    {
        yield 'the controller throws' => ['controller'];
        yield 'the request cannot be converted' => ['request'];
        yield 'the response cannot be converted' => ['response'];
        yield 'the response cannot be sent' => ['respond'];
    }

    #[DataProvider('failureProvider')]
    public function testARequestAfterAFailedOneStartsClean(string $failure): void
    {
        $first = $this->request($failure === 'controller' ? '/throws' : '/failing');

        $exitCode = $this->serve([$first, $this->request('/next')], $failure);

        self::assertSame(0, $exitCode);
        self::assertCount(1, $this->errors);
        self::assertStringContainsString('failed', $this->errors[0]);
        self::assertSame([200], $this->responses);
        $this->assertEveryRequestStartedWithoutAScope();

        $names = $this->exportedNames();
        self::assertSame('GET next', array_pop($names));
        // a request that never reached the kernel has no span, every other one has exactly one
        self::assertCount($failure === 'request' ? 0 : 1, $names);
        $this->assertIsARootOfItsOwnTrace($this->exportedSpan(count($names)));
    }

    public function testServesAKernelThatCannotTerminate(): void
    {
        $kernel = new class implements HttpKernelInterface {
            public function handle(
                Request $request,
                int $type = self::MAIN_REQUEST,
                bool $catch = true,
            ): Response {
                return new Response('ok');
            }
        };

        $this->serve([$this->request('/first')], kernel: $kernel);

        self::assertSame([200], $this->responses);
    }

    /**
     * @param list<ServerRequestInterface> $requests
     */
    private function serve(array $requests, ?string $failure = null, ?HttpKernelInterface $kernel = null): int
    {
        $roadRunner = $this->createMock(WorkerInterface::class);
        $roadRunner->method('error')->willReturnCallback(function (string $error): void {
            $this->errors[] = $error;
        });
        $worker = $this->createMock(PSR7WorkerInterface::class);
        $worker->method('getWorker')->willReturn($roadRunner);
        $worker->method('waitRequest')->willReturnCallback(function () use (&$requests): ?ServerRequestInterface {
            $this->waits[] = [
                'scope' => Context::storage()->scope() !== $this->configurationScope,
                'exported' => $this->exportedNames(),
            ];

            return array_shift($requests);
        });
        $sent = 0;
        $worker->method('respond')->willReturnCallback(
            function (ResponseInterface $response) use ($failure, &$sent): void {
                if ($failure === 'respond' && $sent++ === 0) {
                    throw new RuntimeException('respond failed');
                }
                $this->responses[] = $response->getStatusCode();
            },
        );

        return (new Runner(
            $kernel ?? new HttpKernel($this->dispatcher, new ControllerResolver(), new RequestStack()),
            $failure === 'request' ? $this->requestFactoryThatFailsOnce() : null,
            $failure === 'response' ? $this->responseFactoryThatFailsOnce() : null,
            $worker,
        ))->run();
    }

    private function requestFactoryThatFailsOnce(): HttpFoundationFactoryInterface
    {
        $calls = 0;
        $factory = $this->createMock(HttpFoundationFactoryInterface::class);
        $factory->method('createRequest')->willReturnCallback(
            static function (ServerRequestInterface $request) use (&$calls): Request {
                if ($calls++ === 0) {
                    throw new RuntimeException('createRequest failed');
                }

                return (new HttpFoundationFactory())->createRequest($request);
            },
        );

        return $factory;
    }

    private function responseFactoryThatFailsOnce(): HttpMessageFactoryInterface
    {
        $calls = 0;
        $factory = $this->createMock(HttpMessageFactoryInterface::class);
        $factory->method('createResponse')->willReturnCallback(
            static function (Response $response) use (&$calls): ResponseInterface {
                if ($calls++ === 0) {
                    throw new RuntimeException('createResponse failed');
                }

                return (new PsrHttpFactory())->createResponse($response);
            },
        );

        return $factory;
    }

    /**
     * @param array<string, string> $headers
     */
    private function request(string $path, array $headers = []): ServerRequestInterface
    {
        return new ServerRequest('GET', 'http://localhost' . $path, $headers);
    }

    private function batchingProvider(?ParentBased $sampler = null): TracerProvider
    {
        return new TracerProvider(
            new BatchSpanProcessor(new InMemoryExporter($this->exported), Clock::getDefault()),
            sampler: $sampler ?? new AlwaysOnSampler(),
        );
    }

    private function useTracerProvider(TracerProviderInterface $tracerProvider): void
    {
        $this->configuration?->detach();
        $this->configuration = Configurator::create()
            ->withTracerProvider($tracerProvider)
            ->withPropagator(TraceContextPropagator::getInstance())
            ->activate();
        $this->configurationScope = Context::storage()->scope();
    }

    private function assertEveryRequestStartedWithoutAScope(): void
    {
        self::assertNotSame([], $this->waits);
        self::assertSame(array_fill(0, count($this->waits), false), array_column($this->waits, 'scope'));
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
    }

    private function assertIsARootOfItsOwnTrace(ImmutableSpan $span): void
    {
        self::assertFalse($span->getParentContext()->isValid());
        self::assertNotSame(self::UNSAMPLED_TRACE, $span->getTraceId());
        foreach ($this->exported as $other) {
            if ($other !== $span) {
                self::assertNotSame($other->getTraceId(), $span->getTraceId());
            }
        }
    }

    private function exportedSpan(int $index): ImmutableSpan
    {
        $span = $this->exported[$index] ?? null;
        self::assertNotNull($span);

        return $span;
    }

    /**
     * @return list<string>
     */
    private function exportedNames(): array
    {
        return array_values(array_map(
            static fn(ImmutableSpan $span): string => $span->getName(),
            $this->exported->getArrayCopy(),
        ));
    }
}

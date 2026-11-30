<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use ArrayObject;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use OpenTelemetry\Context\Propagation\TextMapPropagatorInterface;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Filesystem\Filesystem;

class ServicesTest extends TestCase
{
    private string $workDir;
    /** @var ArrayObject<int, ImmutableSpan> */
    private ArrayObject $spans;
    private TracerProvider $tracerProvider;
    private TextMapPropagatorInterface $propagator;
    private ScopeInterface $scope;

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-services-', true);
        (new Filesystem())->mkdir($this->workDir);

        $this->spans = new ArrayObject();
        $this->tracerProvider = new TracerProvider(new SimpleSpanProcessor(new InMemoryExporter($this->spans)));
        $this->propagator = $this->createMock(TextMapPropagatorInterface::class);
        $this->scope = Configurator::create()
            ->withTracerProvider($this->tracerProvider)
            ->withPropagator($this->propagator)
            ->activate();
    }

    protected function tearDown(): void
    {
        $this->scope->detach();
        (new Filesystem())->remove($this->workDir);

        parent::tearDown();
    }

    public function testAutowiresTheProvidersOfTheSdk(): void
    {
        $kernel = new ServicesTestKernel(['app_name' => 'my-app'], $this->workDir);
        $kernel->boot();

        $consumer = $kernel->getContainer()->get(ServiceConsumer::class);

        self::assertInstanceOf(ServiceConsumer::class, $consumer);
        self::assertSame($this->tracerProvider, $consumer->tracerProvider);
        self::assertSame($this->propagator, $consumer->propagator);

        $kernel->shutdown();
    }

    public function testTheTracerHasTheAppNameAsItsScope(): void
    {
        $kernel = new ServicesTestKernel(['app_name' => 'my-app'], $this->workDir);
        $kernel->boot();

        $consumer = $kernel->getContainer()->get(ServiceConsumer::class);
        self::assertInstanceOf(ServiceConsumer::class, $consumer);
        $consumer->tracer->spanBuilder('work')->startSpan()->end();

        self::assertCount(1, $this->spans);
        self::assertSame('my-app', $this->spans[0]?->getInstrumentationScope()->getName());

        $kernel->shutdown();
    }

    public function testADefinitionOfTheServiceWins(): void
    {
        $kernel = new ServicesTestKernel(['app_name' => 'my-app'], $this->workDir, ownTracerProvider: true);
        $kernel->boot();

        $consumer = $kernel->getContainer()->get(ServiceConsumer::class);

        self::assertInstanceOf(ServiceConsumer::class, $consumer);
        self::assertInstanceOf(OwnTracerProvider::class, $consumer->tracerProvider);

        $kernel->shutdown();
    }
}

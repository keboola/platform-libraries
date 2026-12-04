<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use ArrayObject;
use Generator;
use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\NoopTracer;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use OpenTelemetry\Context\Propagation\TextMapPropagatorInterface;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionClassConstant;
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

    public function testTheConstantIsTheIdOfTheTracerService(): void
    {
        // the id is public API: services write it in their own configuration
        $id = (new ReflectionClassConstant(KeboolaOpenTelemetryBundle::class, 'TRACER_SERVICE_ID'))->getValue();
        self::assertSame('keboola_open_telemetry.tracer', $id);
    }

    public function testAutowiresTracerInterfaceToTheTracerOfTheApp(): void
    {
        $kernel = new TracerKernel($this->workDir);
        $kernel->boot();

        $consumer = $kernel->getContainer()->get(TracerConsumer::class);
        self::assertInstanceOf(TracerConsumer::class, $consumer);
        $consumer->anything->spanBuilder('work')->startSpan()->end();

        $byId = $kernel->getContainer()->get(ServiceConsumer::class);
        self::assertInstanceOf(ServiceConsumer::class, $byId);
        self::assertSame($byId->tracer, $consumer->anything);
        self::assertCount(1, $this->spans);
        self::assertSame('my-app', $this->spans[0]?->getInstrumentationScope()->getName());
        // an optional argument that got null before now gets the tracer too (record 0039)
        self::assertSame($consumer->anything, $consumer->optional);

        $kernel->shutdown();
    }

    public static function ownTracerProvider(): Generator
    {
        yield 'a definition' => [TracerKernel::OWN_DEFINITION];
        yield 'an alias' => [TracerKernel::OWN_ALIAS];
    }

    /**
     * @param TracerKernel::OWN_* $own
     */
    #[DataProvider('ownTracerProvider')]
    public function testTheTracerInterfaceOfTheApplicationWins(string $own): void
    {
        $kernel = new TracerKernel($this->workDir, $own);
        $kernel->boot();

        $consumer = $kernel->getContainer()->get(TracerConsumer::class);

        self::assertInstanceOf(TracerConsumer::class, $consumer);
        self::assertSame(NoopTracer::getInstance(), $consumer->anything);

        $kernel->shutdown();
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Closure;
use Generator;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextSerializer;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextStamp;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Ping;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Transports;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanContext;
use OpenTelemetry\API\Trace\TraceFlags;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\MessageBus;
use Symfony\Component\Messenger\Stamp\ReceivedStamp;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * The headers of the default serializer through the code of each transport. The queues behind them are replaced:
 * SQS and Pub/Sub give back what was sent, Azure Service Bus gives back the custom properties in quotes.
 */
class TransportRoundTripTest extends TestCase
{
    private const TRACEPARENT = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01';

    private ScopeInterface $scope;

    protected function setUp(): void
    {
        parent::setUp();

        $this->scope = Context::storage()->attach(Span::wrap(SpanContext::create(
            '0af7651916cd43dd8448eb211c80319c',
            'b7ad6b7169203331',
            TraceFlags::SAMPLED,
        ))->storeInContext(
            Configurator::create()->withPropagator(TraceContextPropagator::getInstance())->storeInContext(),
        ));
    }

    protected function tearDown(): void
    {
        $this->scope->detach();

        parent::tearDown();
    }

    public static function transportProvider(): Generator
    {
        yield 'SQS' => [Transports::sqs(...)];
        yield 'Pub/Sub' => [Transports::pubSub(...)];
        yield 'Azure Service Bus' => [Transports::azureServiceBus(...)];
        yield 'Doctrine' => [Transports::doctrine(...)];
        yield 'in-memory' => [Transports::inMemory(...)];
    }

    /**
     * @param Closure(self, SerializerInterface, SerializerInterface, Envelope): Envelope $roundTrip
     */
    #[DataProvider('transportProvider')]
    public function testAConsumerWithThePackageGetsTheContext(Closure $roundTrip): void
    {
        $serializer = new TraceContextSerializer(new PhpSerializer());

        $received = $roundTrip($this, $serializer, $serializer, new Envelope(new Ping('hello')));

        self::assertEquals(new Ping('hello'), $received->getMessage());
        self::assertSame(
            ['traceparent' => self::TRACEPARENT],
            $received->last(TraceContextStamp::class)?->carrier,
        );
    }

    /**
     * @param Closure(self, SerializerInterface, SerializerInterface, Envelope): Envelope $roundTrip
     */
    #[DataProvider('transportProvider')]
    public function testAConsumerWithoutThePackageDecodesTheMessage(Closure $roundTrip): void
    {
        $received = $roundTrip(
            $this,
            new TraceContextSerializer(new PhpSerializer()),
            new PhpSerializer(),
            new Envelope(new Ping('hello')),
        );

        self::assertEquals(new Ping('hello'), $received->getMessage());
        self::assertNull($received->last(TraceContextStamp::class));
    }

    public static function systemProvider(): Generator
    {
        yield 'SQS' => [Transports::sqs(...), 'aws_sqs'];
        yield 'Pub/Sub' => [Transports::pubSub(...), 'gcp_pubsub'];
        yield 'Azure Service Bus' => [Transports::azureServiceBus(...), 'servicebus'];
        yield 'Doctrine' => [Transports::doctrine(...), null];
        yield 'in-memory' => [Transports::inMemory(...), null];
    }

    /**
     * What a receiver of each transport gives back is what the span of a worker is described by (record 0041).
     *
     * @param Closure(self, SerializerInterface, SerializerInterface, Envelope): Envelope $roundTrip
     */
    #[DataProvider('systemProvider')]
    public function testTheSpanOfAMessageFromEachTransportNamesItsSystem(Closure $roundTrip, ?string $system): void
    {
        $exporter = new InMemoryExporter();
        $scope = Context::storage()->attach(
            Configurator::create()
                ->withTracerProvider(new TracerProvider(new SimpleSpanProcessor($exporter)))
                ->storeInContext(),
        );
        $serializer = new PhpSerializer();

        $received = $roundTrip($this, $serializer, $serializer, new Envelope(new Ping('hello')));
        (new MessageBus())->dispatch($received->with(new ReceivedStamp('transport')));

        $scope->detach();
        // the round trip makes spans of its own, such as that of the send
        /** @var list<SpanDataInterface> $exported */
        $exported = $exporter->getSpans();
        $consumes = array_values(array_filter(
            $exported,
            static fn(SpanDataInterface $span): bool => $span->getName() === 'CONSUME ' . Ping::class,
        ));
        self::assertCount(1, $consumes);
        $attributes = $consumes[0]->getAttributes()->toArray();
        self::assertSame($system, $attributes['messaging.system'] ?? null);
        self::assertSame('transport', $attributes['messaging.destination.name'] ?? null);
    }

    /**
     * @template T of object
     * @param class-string<T> $class
     * @return T&\PHPUnit\Framework\MockObject\MockObject
     */
    public function double(string $class): object
    {
        return $this->createMock($class);
    }
}

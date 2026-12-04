<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use AymDev\MessengerAzureBundle\Messenger\Stamp\AzureBrokerPropertiesStamp;
use AymDev\MessengerAzureBundle\Messenger\Stamp\AzureMessageStamp;
use Generator;
use Google\Cloud\PubSub\Message as PubSubMessage;
use Keboola\OpenTelemetryBundle\Messenger\ConsumeSpanAttributes;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Ping;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextStorageScopeInterface;
use OpenTelemetry\SDK\Trace\ReadableSpanInterface;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PetitPress\GpsMessengerBundle\Transport\Stamp\GpsReceivedStamp;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Messenger\Bridge\AmazonSqs\Transport\AmazonSqsReceivedStamp;
use Symfony\Component\Messenger\Bridge\Doctrine\Transport\DoctrineReceivedStamp;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\MessageBus;
use Symfony\Component\Messenger\Stamp\ReceivedStamp;
use Symfony\Component\Messenger\Stamp\SentStamp;
use Symfony\Component\Messenger\Stamp\SentToFailureTransportStamp;
use Symfony\Component\Messenger\Stamp\StampInterface;
use Symfony\Component\Messenger\Transport\Sync\SyncTransport;

/**
 * The span that the instrumentation of contrib starts around a message gets the attributes of the semantic
 * conventions for messaging when a worker or a `sync://` transport dispatches the message (record 0041). The span is
 * the real one: its instrumentation is registered in this process, as it is in a service.
 */
class ConsumeSpanAttributesTest extends TestCase
{
    private InMemoryExporter $exporter;
    private ?ContextStorageScopeInterface $before = null;

    protected function setUp(): void
    {
        parent::setUp();

        $this->exporter = new InMemoryExporter();
        $this->before = Context::storage()->scope();
        Context::storage()->attach(
            Configurator::create()
                ->withTracerProvider(new TracerProvider(new SimpleSpanProcessor($this->exporter)))
                ->storeInContext(),
        );
    }

    protected function tearDown(): void
    {
        while (($scope = Context::storage()->scope()) !== null && $scope !== $this->before) {
            $scope->detach();
        }

        parent::tearDown();
    }

    public static function brokerProvider(): Generator
    {
        yield 'Amazon SQS' => [new AmazonSqsReceivedStamp('receipt-handle'), 'aws_sqs'];
        yield 'Google Pub/Sub' => [new GpsReceivedStamp(new PubSubMessage(['data' => ''])), 'gcp_pubsub'];
        yield 'Azure Service Bus' => [new AzureMessageStamp('queue', 'body'), 'servicebus'];
    }

    #[DataProvider('brokerProvider')]
    public function testAMessageOfAKnownBrokerGetsTheSystemOfTheBroker(StampInterface $stamp, string $system): void
    {
        (new MessageBus())->dispatch(new Envelope(new Ping('hello'), [new ReceivedStamp('notifications'), $stamp]));

        self::assertSame(
            [
                'messaging.operation.type' => 'process',
                'messaging.operation.name' => 'process',
                'messaging.destination.name' => 'notifications',
                'messaging.system' => $system,
            ],
            $this->messagingAttributes($this->span('CONSUME ' . Ping::class)),
        );
    }

    public function testAMessageOfAnUnknownTransportGetsNoSystem(): void
    {
        (new MessageBus())->dispatch(new Envelope(new Ping('hello'), [
            new ReceivedStamp('async'),
            new DoctrineReceivedStamp('1'),
        ]));

        self::assertSame(
            [
                'messaging.operation.type' => 'process',
                'messaging.operation.name' => 'process',
                'messaging.destination.name' => 'async',
            ],
            $this->messagingAttributes($this->span('CONSUME ' . Ping::class)),
        );
    }

    public function testAMessageFromTheFailureTransportGetsNoSystem(): void
    {
        // the stamp of Pub/Sub is sent along with the message, so it may name a broker that this transport is not
        (new MessageBus())->dispatch(new Envelope(new Ping('hello'), [
            new GpsReceivedStamp(new PubSubMessage(['data' => ''])),
            new SentToFailureTransportStamp('async'),
            new ReceivedStamp('failed'),
        ]));

        self::assertSame(
            [
                'messaging.operation.type' => 'process',
                'messaging.operation.name' => 'process',
                'messaging.destination.name' => 'failed',
            ],
            $this->messagingAttributes($this->span('CONSUME ' . Ping::class)),
        );
    }

    public function testTheStampThatAzureReadsWhenItSendsDoesNotMakeAMessageAServiceBusOne(): void
    {
        // a stamp that a producer sets, and that the serializer sends along, on a message of another transport
        (new MessageBus())->dispatch(new Envelope(new Ping('hello'), [
            new AzureBrokerPropertiesStamp(sessionId: 'session'),
            new ReceivedStamp('async'),
            new DoctrineReceivedStamp('1'),
        ]));

        self::assertArrayNotHasKey(
            'messaging.system',
            $this->messagingAttributes($this->span('CONSUME ' . Ping::class)),
        );
    }

    public function testAMessageWithStampsOfTwoBrokersGetsNoSystem(): void
    {
        // received from one broker, with the stamp of another that the message carried
        (new MessageBus())->dispatch(new Envelope(new Ping('hello'), [
            new GpsReceivedStamp(new PubSubMessage(['data' => ''])),
            new ReceivedStamp('async'),
            new AmazonSqsReceivedStamp('receipt-handle'),
        ]));

        self::assertSame(
            [
                'messaging.operation.type' => 'process',
                'messaging.operation.name' => 'process',
                'messaging.destination.name' => 'async',
            ],
            $this->messagingAttributes($this->span('CONSUME ' . Ping::class)),
        );
    }

    public function testAMessageOfASyncTransportGetsTheAttributesAsWell(): void
    {
        // every message that is received has them, whatever its transport: this one is received as it is sent
        $bus = new MessageBus();

        (new SyncTransport($bus))->send(new Envelope(new Ping('hello'), [new SentStamp('sender', 'sync_transport')]));

        self::assertSame(
            [
                'messaging.operation.type' => 'process',
                'messaging.operation.name' => 'process',
                'messaging.destination.name' => 'sync_transport',
            ],
            $this->messagingAttributes($this->span('CONSUME ' . Ping::class)),
        );
    }

    public function testAMessageThatIsNotReceivedGetsNoMessagingAttributes(): void
    {
        // a stamp of a broker alone does not make a message a received one
        (new MessageBus())->dispatch(new Envelope(new Ping('hello'), [new AmazonSqsReceivedStamp('receipt-handle')]));

        self::assertSame([], $this->messagingAttributes($this->span('DISPATCH ' . Ping::class)));
    }

    public function testAMessageWithoutAnEnvelopeGetsNoMessagingAttributes(): void
    {
        (new MessageBus())->dispatch(new Ping('hello'));

        self::assertSame([], $this->messagingAttributes($this->span('DISPATCH ' . Ping::class)));
    }

    public function testASpanThatIsNotAnSdkSpanIsLeftAlone(): void
    {
        $scope = Span::getInvalid()->activate();

        // a hook that throws is only a warning of PHP, so the function is called as a test does
        ConsumeSpanAttributes::describe(new Envelope(new Ping('hello'), [new ReceivedStamp('async')]));

        $scope->detach();
        self::assertSame([], $this->exporter->getSpans());
    }

    public static function otherSpanProvider(): Generator
    {
        yield 'an internal span' => [SpanKind::KIND_INTERNAL, 'io.opentelemetry.contrib.php.symfony_messenger'];
        yield 'a producer span' => [SpanKind::KIND_PRODUCER, 'io.opentelemetry.contrib.php.symfony_messenger'];
        yield 'a consumer span of another scope' => [SpanKind::KIND_CONSUMER, 'another.scope'];
    }

    /**
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('otherSpanProvider')]
    public function testNoOtherSpanGetsTheAttributes(int $kind, string $scope): void
    {
        $span = (new TracerProvider())->getTracer($scope)->spanBuilder('other')->setSpanKind($kind)->startSpan();
        $active = $span->activate();

        ConsumeSpanAttributes::describe(new Envelope(new Ping('hello'), [new ReceivedStamp('async')]));

        $active->detach();
        self::assertInstanceOf(ReadableSpanInterface::class, $span);
        self::assertSame([], $this->messagingAttributes($span->toSpanData()));
    }

    private function span(string $name): SpanDataInterface
    {
        /** @var list<SpanDataInterface> $exported */
        $exported = $this->exporter->getSpans();
        $spans = array_values(array_filter(
            $exported,
            static fn(SpanDataInterface $span): bool => $span->getName() === $name,
        ));
        self::assertCount(1, $spans, 'spans "' . $name . '"');

        return $spans[0];
    }

    /**
     * @return array<string, mixed>
     */
    private function messagingAttributes(SpanDataInterface $span): array
    {
        $attributes = [];
        foreach ($span->getAttributes()->toArray() as $key => $value) {
            if (str_starts_with((string) $key, 'messaging.')) {
                $attributes[(string) $key] = $value;
            }
        }

        return $attributes;
    }
}

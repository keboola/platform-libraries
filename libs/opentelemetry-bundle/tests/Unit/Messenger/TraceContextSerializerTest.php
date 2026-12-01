<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Generator;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextSerializer;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextStamp;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\FixedShapeSerializer;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Ping;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\StampDroppingSerializer;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanContext;
use OpenTelemetry\API\Trace\TraceFlags;
use OpenTelemetry\API\Trace\TraceState;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\Propagation\TextMapPropagatorInterface;
use OpenTelemetry\Context\ScopeInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Stamp\SerializerStamp;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Throwable;

class TraceContextSerializerTest extends TestCase
{
    private const TRACE_ID = '0af7651916cd43dd8448eb211c80319c';
    private const SPAN_ID = 'b7ad6b7169203331';
    private const TRACEPARENT = '00-' . self::TRACE_ID . '-' . self::SPAN_ID . '-01';

    /** @var list<ScopeInterface> */
    private array $scopes = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->usePropagator(TraceContextPropagator::getInstance());
    }

    protected function tearDown(): void
    {
        while (($scope = array_pop($this->scopes)) !== null) {
            $scope->detach();
        }

        parent::tearDown();
    }

    public static function serializerProvider(): Generator
    {
        yield 'PHP serializer' => [new PhpSerializer()];
        yield 'Symfony Serializer (JSON)' => [Serializer::create()];
    }

    #[DataProvider('serializerProvider')]
    public function testCarriesTheActiveSpanFromEncodeToDecode(SerializerInterface $inner): void
    {
        $serializer = new TraceContextSerializer($inner);
        $this->activateSpan('vendor=value');

        $encoded = $serializer->encode(new Envelope(new Ping('hello')));
        $decoded = $serializer->decode($encoded);

        self::assertSame(self::TRACEPARENT, self::header($encoded, 'traceparent'));
        self::assertSame('vendor=value', self::header($encoded, 'tracestate'));
        self::assertEquals(
            ['traceparent' => self::TRACEPARENT, 'tracestate' => 'vendor=value'],
            $decoded->last(TraceContextStamp::class)?->carrier,
        );
        self::assertEquals(new Ping('hello'), $decoded->getMessage());
    }

    #[DataProvider('serializerProvider')]
    public function testAddsNothingWithoutAnActiveSpan(SerializerInterface $inner): void
    {
        $serializer = new TraceContextSerializer($inner);
        $envelope = new Envelope(new Ping('hello'));

        $encoded = $serializer->encode($envelope);

        self::assertSame($inner->encode($envelope), $encoded);
        self::assertNull($serializer->decode($encoded)->last(TraceContextStamp::class));
    }

    #[DataProvider('serializerProvider')]
    public function testAConsumerWithoutThePackageDecodesTheMessage(SerializerInterface $inner): void
    {
        $this->activateSpan();

        $encoded = (new TraceContextSerializer($inner))->encode(new Envelope(new Ping('hello')));

        /** @var array{body: string, headers?: array<string, string>} $encoded */
        self::assertEquals(new Ping('hello'), $inner->decode($encoded)->getMessage());
    }

    #[DataProvider('serializerProvider')]
    public function testDoesNotSendTheReceivedContextAgain(SerializerInterface $inner): void
    {
        $serializer = new TraceContextSerializer($inner);
        /** @var array{body: string, headers?: array<string, string>} $message */
        $message = $inner->encode(new Envelope(new Ping('hello')));
        $headers = ($message['headers'] ?? []) + ['traceparent' => self::TRACEPARENT];
        $received = $serializer->decode(['headers' => $headers] + $message);
        self::assertNotNull($received->last(TraceContextStamp::class));

        $encoded = $serializer->encode($received);

        self::assertNull(self::header($encoded, 'traceparent'));
        /** @var array{body: string, headers?: array<string, string>} $encoded */
        self::assertNull($inner->decode($encoded)->last(TraceContextStamp::class));
    }

    public function testAddsOnlyTheHeadersOfW3cTraceContext(): void
    {
        $propagator = $this->createStub(TextMapPropagatorInterface::class);
        $propagator->method('inject')->willReturnCallback(static function (array &$carrier): void {
            $carrier['baggage'] = 'user=1';
            $carrier['x-datadog-trace-id'] = '1';
            $carrier['traceparent'] = self::TRACEPARENT;
        });
        $this->usePropagator($propagator);

        $encoded = (new TraceContextSerializer(new PhpSerializer()))->encode(new Envelope(new Ping('hello')));

        self::assertSame(['traceparent' => self::TRACEPARENT], $encoded['headers'] ?? null);
    }

    public function testReplacesTraceHeadersThatTheInnerSerializerWrites(): void
    {
        $inner = $this->createStub(SerializerInterface::class);
        $inner->method('encode')->willReturn([
            'body' => 'x',
            'headers' => ['TraceParent' => 'stale', 'tracestate' => 'stale=1', 'type' => 'Ping'],
        ]);
        $this->activateSpan();

        $encoded = (new TraceContextSerializer($inner))->encode(new Envelope(new Ping('hello')));

        self::assertSame(
            ['body' => 'x', 'headers' => ['type' => 'Ping', 'traceparent' => self::TRACEPARENT]],
            $encoded,
        );
    }

    /**
     * The shapes of the received headers: what SQS, Pub/Sub and Doctrine return, and what the REST API of
     * Azure Service Bus returns, as HTTP response headers with the values of the properties in quotes.
     */
    public static function receivedHeadersProvider(): Generator
    {
        yield 'SQS message attributes, Pub/Sub and Doctrine' => [['traceparent' => self::TRACEPARENT]];
        yield 'Azure Service Bus' => [[
            'brokerproperties' => ['{"MessageId":"m1","DeliveryCount":1,"SequenceNumber":1}'],
            'content-type' => ['application/atom+xml;type=entry;charset=utf-8'],
            'traceparent' => ['"' . self::TRACEPARENT . '"'],
        ]];
        yield 'quoted string' => [['traceparent' => '"' . self::TRACEPARENT . '"']];
        yield 'list of one value' => [['traceparent' => [self::TRACEPARENT]]];
        yield 'other letter case' => [['TraceParent' => self::TRACEPARENT]];
        yield 'Azure Service Bus with a producer of Datadog' => [[
            'traceparent' => ['"' . self::TRACEPARENT . '"'],
            'x-datadog-trace-id' => ['"9532127138774266268"'],
            'x-datadog-parent-id' => ['"13235353014750950193"'],
        ]];
    }

    /**
     * @param array<string, mixed> $headers
     */
    #[DataProvider('receivedHeadersProvider')]
    public function testReadsTheContextFromReceivedHeaders(array $headers): void
    {
        $serializer = new TraceContextSerializer(new PhpSerializer());

        $decoded = $serializer->decode(['headers' => $headers] + $this->encodedPing());

        self::assertSame(
            ['traceparent' => self::TRACEPARENT],
            $decoded->last(TraceContextStamp::class)?->carrier,
        );
    }

    public function testReadsAQuotedTracestate(): void
    {
        $serializer = new TraceContextSerializer(new PhpSerializer());

        $decoded = $serializer->decode(['headers' => [
            'traceparent' => ['"' . self::TRACEPARENT . '"'],
            'tracestate' => ['"vendor=value"'],
        ]] + $this->encodedPing());

        self::assertSame(
            ['traceparent' => self::TRACEPARENT, 'tracestate' => 'vendor=value'],
            $decoded->last(TraceContextStamp::class)?->carrier,
        );
    }

    public static function headersWithoutContextProvider(): Generator
    {
        yield 'no headers key' => [[]];
        yield 'empty headers' => [['headers' => []]];
        yield 'headers that are no array' => [['headers' => 'nothing']];
        yield 'only tracestate' => [['headers' => ['tracestate' => 'vendor=value']]];
        yield 'empty list' => [['headers' => ['traceparent' => []]]];
        yield 'number' => [['headers' => ['traceparent' => 5]]];
    }

    /**
     * @param array<string, mixed> $encoded
     */
    #[DataProvider('headersWithoutContextProvider')]
    public function testDecodesAMessageWithoutContext(array $encoded): void
    {
        $serializer = new TraceContextSerializer(new PhpSerializer());

        $decoded = $serializer->decode($encoded + $this->encodedPing());

        self::assertEquals(new Ping('hello'), $decoded->getMessage());
        self::assertNull($decoded->last(TraceContextStamp::class));
    }

    public function testWorksWithASerializerThatDropsHeadersAndStamps(): void
    {
        $serializer = new TraceContextSerializer(new StampDroppingSerializer());
        $this->activateSpan();

        $encoded = $serializer->encode(new Envelope(new Ping('hello')));
        // the transport sends the body only
        $decoded = $serializer->decode(['body' => $encoded['body']]);

        self::assertEquals(new Ping('hello'), $decoded->getMessage());
        self::assertSame([], $decoded->all());
    }

    public function testReadsTheContextThatAProducerOfDatadogPutIntoItsStamp(): void
    {
        $inner = new PhpSerializer();
        $encoded = $inner->encode(new Envelope(new Ping('hello'), [self::datadogStamp()]));

        $decoded = (new TraceContextSerializer($inner))->decode($encoded);

        self::assertSame(
            ['traceparent' => self::TRACEPARENT, 'tracestate' => 'dd=s:1;p:b7ad6b7169203331'],
            $decoded->last(TraceContextStamp::class)?->carrier,
        );
        self::assertCount(1, $decoded->all(SerializerStamp::class));
    }

    public static function traceparentHeaderProvider(): Generator
    {
        yield 'valid' => [self::TRACEPARENT];
        yield 'not valid' => ['garbage'];
    }

    #[DataProvider('traceparentHeaderProvider')]
    public function testReadsTheStampOfDatadogOnlyWithoutATraceparentHeader(string $header): void
    {
        $inner = new PhpSerializer();
        $encoded = $inner->encode(new Envelope(new Ping('hello'), [self::datadogStamp()]));

        $decoded = (new TraceContextSerializer($inner))->decode(
            ['headers' => ['traceparent' => $header]] + $encoded,
        );

        self::assertSame(['traceparent' => $header], $decoded->last(TraceContextStamp::class)?->carrier);
    }

    public function testNeverWritesTheStampOfDatadog(): void
    {
        $this->activateSpan();

        $encoded = (new TraceContextSerializer(new PhpSerializer()))->encode(new Envelope(new Ping('hello')));

        /** @var array{body: string, headers?: array<string, string>} $encoded */
        self::assertSame([], (new PhpSerializer())->decode($encoded)->all(SerializerStamp::class));
    }

    public static function foreignShapeProvider(): Generator
    {
        yield 'no body' => [['key' => 'k', 'value' => 'v']];
        yield 'body that is no string' => [['body' => ['a' => 1]]];
        yield 'headers that are a string' => [['body' => 'b', 'headers' => 'a: 1']];
        yield 'headers that are null' => [['body' => 'b', 'headers' => null]];
        yield 'empty' => [[]];
    }

    /**
     * @param array<mixed> $shape
     */
    #[DataProvider('foreignShapeProvider')]
    public function testLeavesTheResultOfAnotherShapeUntouched(array $shape): void
    {
        $serializer = new TraceContextSerializer(new FixedShapeSerializer($shape));
        $this->activateSpan();

        $encoded = $serializer->encode(new Envelope(new Ping('hello')));
        $decoded = $serializer->decode($encoded);

        self::assertSame($shape, $encoded);
        self::assertEquals(new Ping('fixed'), $decoded->getMessage());
        self::assertSame([], $decoded->all());
    }

    public function testIgnoresAStampWithoutAContextOfDatadog(): void
    {
        $inner = new PhpSerializer();
        $encoded = $inner->encode(new Envelope(new Ping('hello'), [
            new SerializerStamp(['groups' => ['a']]),
            new SerializerStamp(['datadog' => 'no array']),
        ]));

        $decoded = (new TraceContextSerializer($inner))->decode($encoded);

        self::assertNull($decoded->last(TraceContextStamp::class));
    }

    public function testPassesOnAFailureOfTheInnerDecode(): void
    {
        $serializer = new TraceContextSerializer(new PhpSerializer());

        $this->expectException(MessageDecodingFailedException::class);

        $decoded = $serializer->decode(['body' => 'garbage', 'headers' => ['traceparent' => self::TRACEPARENT]]);
        // newer versions of Messenger return the failure as the message
        throw $decoded->getMessage() instanceof Throwable
            ? $decoded->getMessage()
            : new RuntimeException('decoded');
    }

    public function testPassesOnAFailureOfTheInnerEncode(): void
    {
        // a serializer that only decodes
        $inner = $this->createStub(SerializerInterface::class);
        $failure = new RuntimeException('Cannot encode');
        $inner->method('encode')->willThrowException($failure);
        $this->activateSpan();

        $this->expectExceptionObject($failure);

        (new TraceContextSerializer($inner))->encode(new Envelope(new Ping('hello')));
    }

    public function testAFailingPropagatorDoesNotStopTheMessage(): void
    {
        $propagator = $this->createStub(TextMapPropagatorInterface::class);
        $propagator->method('inject')->willThrowException(new RuntimeException('broken'));
        $this->usePropagator($propagator);
        $inner = new PhpSerializer();
        $envelope = new Envelope(new Ping('hello'));

        $encoded = (new TraceContextSerializer($inner))->encode($envelope);

        self::assertSame($inner->encode($envelope), $encoded);
    }

    /**
     * What dd-trace-php 1.5 and newer adds to a sent message.
     */
    private static function datadogStamp(): SerializerStamp
    {
        return new SerializerStamp(['datadog' => [
            'x-datadog-sampling-priority' => '1',
            'x-datadog-tags' => '_dd.p.dm=-0,_dd.p.tid=0af7651916cd43dd',
            'x-datadog-trace-id' => '9532127138774266268',
            'x-datadog-parent-id' => '13235353014750950193',
            'traceparent' => self::TRACEPARENT,
            'tracestate' => 'dd=s:1;p:b7ad6b7169203331',
        ]]);
    }

    private function usePropagator(TextMapPropagatorInterface $propagator): void
    {
        $this->scopes[] = Context::storage()->attach(
            Configurator::create()->withPropagator($propagator)->storeInContext(),
        );
    }

    private function activateSpan(?string $traceState = null): void
    {
        $spanContext = SpanContext::create(
            self::TRACE_ID,
            self::SPAN_ID,
            TraceFlags::SAMPLED,
            $traceState === null ? null : new TraceState($traceState),
        );
        $this->scopes[] = Context::storage()->attach(
            Span::wrap($spanContext)->storeInContext(Context::getCurrent()),
        );
    }

    /**
     * @return array<mixed>
     */
    private function encodedPing(): array
    {
        return (new PhpSerializer())->encode(new Envelope(new Ping('hello')));
    }

    /**
     * @param array<mixed> $encoded
     */
    private static function header(array $encoded, string $name): mixed
    {
        $headers = $encoded['headers'] ?? [];

        return is_array($headers) ? $headers[$name] ?? null : null;
    }
}

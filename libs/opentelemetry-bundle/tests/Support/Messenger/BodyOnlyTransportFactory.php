<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\InMemory\InMemoryTransport;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Symfony\Component\Messenger\Transport\TransportFactoryInterface;
use Symfony\Component\Messenger\Transport\TransportInterface;

/**
 * A transport of an application that sends and receives only the body of a message: `body-only://`.
 *
 * @implements TransportFactoryInterface<TransportInterface>
 */
class BodyOnlyTransportFactory implements TransportFactoryInterface
{
    /**
     * @param array<mixed> $options
     */
    public function createTransport(string $dsn, array $options, SerializerInterface $serializer): TransportInterface
    {
        return new InMemoryTransport(new class ($serializer) implements SerializerInterface {
            public function __construct(private readonly SerializerInterface $serializer)
            {
            }

            public function decode(array $encodedEnvelope): Envelope
            {
                return $this->serializer->decode(['body' => $encodedEnvelope['body']]);
            }

            /**
             * @return array{body: string}
             */
            public function encode(Envelope $envelope): array
            {
                return ['body' => $this->serializer->encode($envelope)['body']];
            }
        });
    }

    /**
     * @param array<mixed> $options
     */
    public function supports(string $dsn, array $options): bool
    {
        return str_starts_with($dsn, 'body-only://');
    }
}

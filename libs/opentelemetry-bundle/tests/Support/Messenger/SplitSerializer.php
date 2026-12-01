<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * Encodes with the serializer of the sender and decodes with the one of the receiver.
 */
class SplitSerializer implements SerializerInterface
{
    public function __construct(
        private readonly SerializerInterface $sender,
        private readonly SerializerInterface $receiver,
    ) {
    }

    public function decode(array $encodedEnvelope): Envelope
    {
        return $this->receiver->decode($encodedEnvelope);
    }

    /**
     * @return array<mixed>
     */
    public function encode(Envelope $envelope): array
    {
        return $this->sender->encode($envelope);
    }
}

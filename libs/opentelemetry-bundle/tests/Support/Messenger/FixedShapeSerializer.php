<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * A serializer of an application whose encoded messages have a shape of their own.
 */
class FixedShapeSerializer implements SerializerInterface
{
    /**
     * @param array<mixed> $shape
     */
    public function __construct(private readonly array $shape)
    {
    }

    /**
     * @param array<mixed> $encodedEnvelope
     */
    public function decode(array $encodedEnvelope): Envelope
    {
        return new Envelope(new Ping('fixed'));
    }

    /**
     * @return array<mixed>
     */
    public function encode(Envelope $envelope): array
    {
        return $this->shape;
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use LogicException;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;

/**
 * A serializer of the application that sends a secret in a header of every message.
 */
class CanaryHeaderSerializer extends PhpSerializer
{
    /**
     * @return array<mixed>
     */
    public function encode(Envelope $envelope): array
    {
        $encoded = parent::encode($envelope);

        return ['headers' => ['X-Api-Key' => Canaries::get('message.header')]] + $encoded;
    }

    /**
     * @param array{body: string, headers?: array<string, string>, extra?: array<string, mixed>} $encodedEnvelope
     */
    public function decode(array $encodedEnvelope): Envelope
    {
        // the header has reached the consumer
        if (($encodedEnvelope['headers']['X-Api-Key'] ?? null) !== Canaries::get('message.header')) {
            throw new LogicException('The message came without its secret header');
        }

        return parent::decode($encodedEnvelope);
    }
}

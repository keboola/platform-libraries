<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * A serializer of an application that keeps only the message: no headers, no stamps.
 */
class StampDroppingSerializer implements SerializerInterface
{
    public function decode(array $encodedEnvelope): Envelope
    {
        return new Envelope(new Ping($encodedEnvelope['body']));
    }

    /**
     * @return array{body: string}
     */
    public function encode(Envelope $envelope): array
    {
        $message = $envelope->getMessage();

        return ['body' => $message instanceof Ping ? $message->text : ''];
    }
}

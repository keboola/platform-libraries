<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Messenger;

use OpenTelemetry\API\Globals;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Stamp\SerializerStamp;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Throwable;

/**
 * Sends the W3C trace context of the sender in the headers of the encoded message (record 0019).
 *
 * @internal
 */
class TraceContextSerializer implements SerializerInterface
{
    private const TRACEPARENT = 'traceparent';
    private const FIELDS = [self::TRACEPARENT, 'tracestate'];

    public function __construct(private readonly SerializerInterface $inner)
    {
    }

    /**
     * @return array<mixed>
     */
    public function encode(Envelope $envelope): array
    {
        /** @var array<mixed> $encoded a serializer of an application may return another shape than the documented one */
        $encoded = $this->inner->encode($envelope);

        // only the shape that Messenger documents, with or without headers, as PhpSerializer leaves them out
        $headers = array_key_exists('headers', $encoded) ? $encoded['headers'] : [];
        if (!is_string($encoded['body'] ?? null) || !is_array($headers)) {
            return $encoded;
        }

        $carrier = array_intersect_key($this->currentContext(), array_flip(self::FIELDS));
        if ($carrier === []) {
            return $encoded;
        }

        foreach (array_keys($headers) as $name) {
            if (in_array(strtolower((string) $name), self::FIELDS, true)) {
                unset($headers[$name]);
            }
        }
        $encoded['headers'] = $headers + $carrier;

        return $encoded;
    }

    /**
     * @param array<mixed> $encodedEnvelope
     */
    public function decode(array $encodedEnvelope): Envelope
    {
        /** @var array{body: string, headers?: array<string, string>} $received whatever the transport received */
        $received = $encodedEnvelope;
        $envelope = $this->inner->decode($received);

        $headers = $encodedEnvelope['headers'] ?? null;
        $carrier = is_array($headers) ? $this->readCarrier($headers) : [];
        if (!$this->hasTraceparent($headers)) {
            $carrier = $this->readDatadogCarrier($envelope);
        }

        return isset($carrier[self::TRACEPARENT]) ? $envelope->with(new TraceContextStamp($carrier)) : $envelope;
    }

    /**
     * @return array<mixed>
     */
    private function currentContext(): array
    {
        $carrier = [];
        try {
            Globals::propagator()->inject($carrier);
        } catch (Throwable) {
            return []; // tracing is best effort
        }

        return (array) $carrier;
    }

    private function hasTraceparent(mixed $headers): bool
    {
        return is_array($headers) && array_key_exists(self::TRACEPARENT, array_change_key_case($headers));
    }

    /**
     * Temporary: dd-trace-php 1.5 and newer sends the context in a stamp, not in a header (record 0019).
     *
     * @return array<string, string>
     */
    private function readDatadogCarrier(Envelope $envelope): array
    {
        foreach ($envelope->all(SerializerStamp::class) as $stamp) {
            /** @var SerializerStamp $stamp */
            $context = $stamp->getContext()['datadog'] ?? null;
            if (is_array($context)) {
                return $this->readCarrier($context);
            }
        }

        return [];
    }

    /**
     * Headers arrive as strings, or, from the REST API of Azure Service Bus, as lists of HTTP header values with
     * the value in quotes.
     *
     * @param array<mixed> $headers
     * @return array<string, string>
     */
    private function readCarrier(array $headers): array
    {
        $carrier = [];
        foreach ($headers as $name => $value) {
            $field = strtolower((string) $name);
            if (!in_array($field, self::FIELDS, true)) {
                continue;
            }
            if (is_array($value)) {
                $value = reset($value);
            }
            if (!is_string($value)) {
                continue;
            }
            if (strlen($value) >= 2 && str_starts_with($value, '"') && str_ends_with($value, '"')) {
                $value = substr($value, 1, -1);
            }
            $carrier[$field] = $value;
        }

        return $carrier;
    }
}

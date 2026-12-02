<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Messenger;

use Symfony\Component\Messenger\Stamp\NonSendableStampInterface;

/**
 * The trace context that a received message carried.
 *
 * @internal
 */
class TraceContextStamp implements NonSendableStampInterface
{
    /**
     * @param array<string, string> $carrier
     */
    public function __construct(public readonly array $carrier)
    {
    }
}

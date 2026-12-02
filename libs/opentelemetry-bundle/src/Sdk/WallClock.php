<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use Closure;
use OpenTelemetry\API\Common\Time\ClockInterface;

/**
 * The span clock of command line processes: the wall clock, read for every timestamp.
 *
 * The SDK clock reads the wall clock once and then adds the monotonic counter, so a process that lives long
 * keeps the error of a paused machine or a stepped clock. This clock never goes back, because a span must
 * not end before it started.
 *
 * @internal
 */
class WallClock implements ClockInterface
{
    /** @var Closure(): int */
    private readonly Closure $wallTimeNanos;
    private int $lastNanos = 0;

    /**
     * @param (Closure(): int)|null $wallTimeNanos epoch time in nanoseconds
     */
    public function __construct(?Closure $wallTimeNanos = null)
    {
        $this->wallTimeNanos = $wallTimeNanos ?? static function (): int {
            // a float cannot hold the epoch time in nanoseconds
            $time = gettimeofday();

            return $time['sec'] * self::NANOS_PER_SECOND + $time['usec'] * self::NANOS_PER_MICROSECOND;
        };
    }

    public function now(): int
    {
        return $this->lastNanos = max($this->lastNanos, ($this->wallTimeNanos)());
    }
}

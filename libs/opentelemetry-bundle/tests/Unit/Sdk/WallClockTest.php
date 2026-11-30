<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Keboola\OpenTelemetryBundle\Sdk\WallClock;
use OpenTelemetry\API\Common\Time\ClockInterface;
use PHPUnit\Framework\TestCase;

class WallClockTest extends TestCase
{
    private const START_NANOS = 1_800_000_000 * ClockInterface::NANOS_PER_SECOND;
    private const HOUR_NANOS = 3600 * ClockInterface::NANOS_PER_SECOND;

    private int $wallTimeNanos = self::START_NANOS;

    public function testFollowsTheWallClockWhenItJumpsForward(): void
    {
        $clock = $this->createClock();
        self::assertSame(self::START_NANOS, $clock->now());

        // e.g. the virtual machine was paused: the monotonic clock stood still
        $this->wallTimeNanos += self::HOUR_NANOS;

        self::assertSame(self::START_NANOS + self::HOUR_NANOS, $clock->now());
    }

    public function testNeverGoesBack(): void
    {
        $clock = $this->createClock();
        self::assertSame(self::START_NANOS, $clock->now());

        $this->wallTimeNanos -= 5 * ClockInterface::NANOS_PER_SECOND;
        self::assertSame(self::START_NANOS, $clock->now());

        $this->wallTimeNanos += 6 * ClockInterface::NANOS_PER_SECOND;
        self::assertSame(self::START_NANOS + ClockInterface::NANOS_PER_SECOND, $clock->now());
    }

    public function testReadsTheWallClockByDefault(): void
    {
        $clock = new WallClock();

        $before = time();
        $now = $clock->now();
        $after = time();

        self::assertGreaterThanOrEqual($before * ClockInterface::NANOS_PER_SECOND, $now);
        self::assertLessThan(($after + 1) * ClockInterface::NANOS_PER_SECOND, $now);
        self::assertGreaterThanOrEqual($now, $clock->now());
    }

    private function createClock(): WallClock
    {
        return new WallClock(fn(): int => $this->wallTimeNanos);
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Messenger;

/**
 * Tells whether this process runs a Messenger worker. The span exporter is built before the container, so the
 * answer is process state, not a service (record 0040).
 *
 * @internal
 */
final class MessengerWorkers
{
    /** @var array<int, true> by the id of the worker */
    private static array $running = [];

    public static function started(int $workerId): void
    {
        self::$running[$workerId] = true;
    }

    public static function stopped(int $workerId): void
    {
        unset(self::$running[$workerId]);
    }

    public static function isRunning(): bool
    {
        return self::$running !== [];
    }

    public static function reset(): void
    {
        self::$running = [];
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

/**
 * The traces whose spans the exporter drops: the provisional span of a console run that turned out to be no trace, and
 * what ran inside it (record 0044). The span exporter is built before the container, so the answer is process state,
 * not a service.
 *
 * @internal
 */
final class DroppedTraces
{
    /** @var array<string, string> the id of the run span, by trace id, as hex */
    private static array $runSpanIds = [];

    public static function add(string $traceId, string $runSpanId): void
    {
        self::$runSpanIds[$traceId] = $runSpanId;
    }

    public static function has(string $traceId): bool
    {
        return isset(self::$runSpanIds[$traceId]);
    }

    /**
     * The run span ends after every other span of its trace: once it is exported, nothing of the trace is left.
     */
    public static function isRunSpan(string $traceId, string $spanId): bool
    {
        return (self::$runSpanIds[$traceId] ?? null) === $spanId;
    }

    public static function forget(string $traceId): void
    {
        unset(self::$runSpanIds[$traceId]);
    }

    public static function reset(): void
    {
        self::$runSpanIds = [];
    }
}

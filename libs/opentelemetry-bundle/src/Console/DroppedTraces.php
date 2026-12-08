<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

/**
 * The traces whose spans the exporter drops: the provisional span of a console run that turned out to be no trace, and
 * what ran inside it (record 0044). The span exporter is built before the container, so the answer is process state,
 * not a service.
 *
 * The registry keeps the last LIMIT traces, whichever exporter is set, and does not forget a trace when its spans are
 * exported: a span that ends after the run span still belongs to a dropped trace. LIMIT is more than the spans that the
 * batch processor holds by default (2048), so a trace is not forgotten while a span of it waits to be exported.
 *
 * @internal
 */
final class DroppedTraces
{
    public const LIMIT = 4096;

    /** @var array<string, true> by trace id, as hex, the oldest first */
    private static array $traceIds = [];

    public static function add(string $traceId): void
    {
        // a trace that is added again is the newest
        unset(self::$traceIds[$traceId]);
        self::$traceIds[$traceId] = true;
        if (count(self::$traceIds) > self::LIMIT) {
            unset(self::$traceIds[array_key_first(self::$traceIds)]);
        }
    }

    public static function has(string $traceId): bool
    {
        return isset(self::$traceIds[$traceId]);
    }

    public static function reset(): void
    {
        self::$traceIds = [];
    }
}

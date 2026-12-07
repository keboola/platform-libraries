<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

/**
 * The time spans in which a console command without a root span runs (record 0043). The span exporter is built before
 * the container, so the answer is process state, not a service. The spans are exported after the command ended, so the
 * filter asks when a span ended, not whether a command runs now.
 *
 * @internal
 */
final class UntracedCommands
{
    /** @var list<array{int, int|null}> start and end of each run, in nanoseconds since the epoch; null while it runs */
    private static array $windows = [];
    private static int $depth = 0;

    public static function started(int $nanos): void
    {
        if (self::$depth++ === 0) {
            self::$windows[] = [$nanos, null];
        }
    }

    public static function ended(int $nanos): void
    {
        if (self::$depth > 0 && --self::$depth === 0) {
            $window = array_pop(self::$windows);
            if ($window !== null) {
                self::$windows[] = [$window[0], $nanos];
            }
        }
    }

    /**
     * Closes the run that is still open: a command that calls `exit()` fires no end event.
     */
    public static function closeAll(int $nanos): void
    {
        while (self::$depth > 0) {
            self::ended($nanos);
        }
    }

    /**
     * Forgets the runs that ended before a time: no span that is still to be exported ended before it.
     */
    public static function forgetBefore(int $nanos): void
    {
        self::$windows = array_values(array_filter(
            self::$windows,
            static fn(array $window): bool => $window[1] === null || $window[1] >= $nanos,
        ));
    }

    public static function covers(int $endNanos): bool
    {
        foreach (self::$windows as [$start, $end]) {
            if ($endNanos >= $start && ($end === null || $endNanos <= $end)) {
                return true;
            }
        }

        return false;
    }

    public static function reset(): void
    {
        self::$windows = [];
        self::$depth = 0;
    }
}

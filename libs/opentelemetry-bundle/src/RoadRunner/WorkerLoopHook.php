<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\RoadRunner;

use Keboola\OpenTelemetryBundle\UnitBoundary;
use Spiral\RoadRunner\Http\HttpWorkerInterface;

use function OpenTelemetry\Instrumentation\hook;

/**
 * Makes each request of a RoadRunner worker one unit of work, whatever runs the worker (record 0018).
 *
 * @internal
 */
final class WorkerLoopHook
{
    private static ?UnitBoundary $unit = null;

    public static function register(): void
    {
        if (!function_exists('OpenTelemetry\Instrumentation\hook')) {
            return;
        }

        // PSR7Worker waits here too. A unit ends only when the next request is asked for: by then the response is
        // sent and the kernel has terminated.
        hook(HttpWorkerInterface::class, 'waitRequest', pre: static function (): void {
            self::$unit?->end();
            self::$unit = UnitBoundary::begin();
        });
    }
}

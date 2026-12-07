<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use Symfony\Component\Console\Application;

/**
 * An application that does work of its own around the one of Symfony Console, as a service does with a run lock.
 */
class ServiceApplication extends Application
{
    use RunsServiceWork;

    /**
     * @param non-empty-string $name
     */
    public static function query(string $name): void
    {
        Globals::tracerProvider()->getTracer('test.db')
            ->spanBuilder($name)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->startSpan()
            ->end();
    }
}

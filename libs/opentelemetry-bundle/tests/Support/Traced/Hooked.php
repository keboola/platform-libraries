<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use OpenTelemetry\API\Instrumentation\WithSpan;

class Hooked
{
    #[WithSpan]
    public function hookedElsewhere(): void
    {
    }

    #[WithSpan('from the attribute')]
    public function tracedTwice(): void
    {
    }
}

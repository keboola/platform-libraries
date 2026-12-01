<?php

declare(strict_types=1);

// Declared before Composer loads, so before the package turns the attributes on.

namespace Keboola\OpenTelemetryBundle\Tests\Support\Early;

use Closure;
use OpenTelemetry\API\Instrumentation\WithSpan;

class LoadedEarly
{
    #[WithSpan('loaded early')]
    public function run(Closure $currentSpan): mixed
    {
        return $currentSpan();
    }
}

#[WithSpan('ran early')]
function ranEarly(?Closure $currentSpan = null): mixed
{
    return $currentSpan === null ? null : $currentSpan();
}

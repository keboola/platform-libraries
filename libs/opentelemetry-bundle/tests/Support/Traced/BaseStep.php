<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use OpenTelemetry\API\Instrumentation\WithSpan;

class BaseStep
{
    #[WithSpan]
    public function execute(): void
    {
    }

    #[WithSpan]
    public function inherited(): void
    {
    }
}

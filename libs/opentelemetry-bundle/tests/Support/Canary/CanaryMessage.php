<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

class CanaryMessage
{
    public function __construct(public string $secret = '')
    {
    }
}

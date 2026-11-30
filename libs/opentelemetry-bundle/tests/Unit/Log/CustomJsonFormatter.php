<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Monolog\Formatter\JsonFormatter;

class CustomJsonFormatter extends JsonFormatter
{
    public static function create(): JsonFormatter
    {
        return new self();
    }
}

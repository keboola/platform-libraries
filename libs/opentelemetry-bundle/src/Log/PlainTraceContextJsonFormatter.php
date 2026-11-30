<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Log;

use Monolog\Formatter\JsonFormatter;

class PlainTraceContextJsonFormatter extends JsonFormatter
{
    use MovesTraceContextToRoot;
}

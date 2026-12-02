<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Monolog\Formatter\JsonFormatter;
use Monolog\Handler\FormattableHandlerInterface;
use Monolog\Handler\HandlerInterface;

class StacktraceConfigurator
{
    public function __invoke(HandlerInterface $handler): void
    {
        if ($handler instanceof FormattableHandlerInterface && $handler->getFormatter() instanceof JsonFormatter) {
            $handler->getFormatter()->includeStacktraces();
        }
    }
}

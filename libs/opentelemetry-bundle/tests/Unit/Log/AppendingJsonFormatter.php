<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Monolog\Formatter\JsonFormatter;
use Monolog\LogRecord;

class AppendingJsonFormatter extends JsonFormatter
{
    protected function normalizeRecord(LogRecord $record): array
    {
        return parent::normalizeRecord($record) + ['app' => 'my-app'];
    }
}

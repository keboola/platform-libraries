<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Monolog\Formatter\FormatterInterface;
use Monolog\Formatter\LineFormatter;
use Monolog\LogRecord;

class PassThroughFormatter implements FormatterInterface
{
    public function __construct(private readonly FormatterInterface $inner)
    {
    }

    public static function around(FormatterInterface $inner): self
    {
        return new self($inner);
    }

    public static function line(): FormatterInterface
    {
        return new LineFormatter();
    }

    public function format(LogRecord $record): mixed
    {
        return $this->inner->format($record);
    }

    public function formatBatch(array $records): mixed
    {
        return $this->inner->formatBatch($records);
    }
}

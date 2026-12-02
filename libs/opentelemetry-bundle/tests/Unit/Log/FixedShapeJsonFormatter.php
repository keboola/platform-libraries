<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Monolog\Formatter\JsonFormatter;
use Monolog\LogRecord;

/**
 * A JSON formatter whose format() differs from the one of Monolog in the shape of its output.
 */
class FixedShapeJsonFormatter extends JsonFormatter
{
    public const NO_NEWLINE = 'no-newline';
    public const RTRIM = 'rtrim';
    public const EMPTY_OBJECT = 'empty-object';
    public const CRLF = 'crlf';
    public const LIST = 'list';

    public function __construct(private readonly string $shape, int $batchMode = self::BATCH_MODE_JSON)
    {
        parent::__construct($batchMode);
    }

    public function format(LogRecord $record): string
    {
        return match ($this->shape) {
            self::NO_NEWLINE => $this->toJson($this->normalizeRecord($record), true),
            self::RTRIM => rtrim(parent::format($record)),
            self::EMPTY_OBJECT => "{}\n",
            self::CRLF => rtrim(parent::format($record)) . "\r\n",
            default => $this->toJson(array_values($this->normalizeRecord($record)), true) . "\n",
        };
    }
}

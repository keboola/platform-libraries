<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Monolog\Formatter\JsonFormatter;
use Throwable;

/**
 * A JSON formatter of an application: stack traces on by default, and the trace of an exception is one string.
 */
class StringTraceJsonFormatter extends JsonFormatter
{
    public function __construct(
        int $batchMode = self::BATCH_MODE_JSON,
        bool $appendNewline = true,
        bool $ignoreEmptyContextAndExtra = false,
        bool $includeStacktraces = true,
    ) {
        parent::__construct($batchMode, $appendNewline, $ignoreEmptyContextAndExtra, $includeStacktraces);
    }

    protected function normalizeException(Throwable $e, int $depth = 0): array
    {
        $data = parent::normalizeException($e, $depth);
        if ($this->includeStacktraces) {
            $data['trace'] = $e->getTraceAsString();
        }

        return $data;
    }
}

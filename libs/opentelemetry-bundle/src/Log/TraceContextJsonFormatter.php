<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Log;

use Monolog\Formatter\JsonFormatter;
use Throwable;

class TraceContextJsonFormatter extends JsonFormatter
{
    use MovesTraceContextToRoot;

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

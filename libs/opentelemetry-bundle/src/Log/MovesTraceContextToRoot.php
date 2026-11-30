<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Log;

use Monolog\LogRecord;

/**
 * For a subclass of Monolog's JsonFormatter. A class that declares normalizeRecord() itself replaces the method of
 * this trait, so it has to alias the trait method and call it.
 */
trait MovesTraceContextToRoot
{
    protected function normalizeRecord(LogRecord $record): array
    {
        $extra = $record->extra;
        $traceContext = [];
        foreach ([TraceContextProcessor::TRACE_ID, TraceContextProcessor::SPAN_ID] as $key) {
            if (isset($extra[$key]) && is_string($extra[$key])) {
                $traceContext[$key] = $extra[$key];
                unset($extra[$key]);
            }
        }

        return [...parent::normalizeRecord($record->with(extra: $extra)), ...$traceContext];
    }

    // older Monolog 3 releases do not call normalizeRecord() for a JSON batch
    protected function formatBatchJson(array $records): string
    {
        return $this->toJson(array_map($this->normalizeRecord(...), $records), true);
    }
}

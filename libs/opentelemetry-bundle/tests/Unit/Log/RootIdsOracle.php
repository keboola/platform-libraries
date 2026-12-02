<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Monolog\LogRecord;

/**
 * A second way to the expected bytes: the formatter itself writes the ids at the root of the record.
 */
trait RootIdsOracle
{
    protected function normalizeRecord(LogRecord $record): array
    {
        $extra = $record->extra;
        $ids = [];
        foreach (['trace_id', 'span_id'] as $key) {
            if (is_string($extra[$key] ?? null)) {
                $ids[$key] = $extra[$key];
                unset($extra[$key]);
            }
        }

        return [...parent::normalizeRecord($record->with(extra: $extra)), ...$ids];
    }
}

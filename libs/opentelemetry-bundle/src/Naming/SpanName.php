<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Naming;

class SpanName
{
    /**
     * The prefix followed by the value when the value is a known one, the prefix alone otherwise. A span name
     * must have few distinct values, so pass the list that the code selects its path from (record 0006).
     *
     * @param list<string> $known
     * @return ($prefix is non-empty-string ? non-empty-string : string)
     */
    public static function known(string $prefix, string $value, array $known): string
    {
        return in_array($value, $known, true) ? $prefix . ' ' . $value : $prefix;
    }
}

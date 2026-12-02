<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Log;

use Monolog\Formatter\FormatterInterface;
use Monolog\Formatter\JsonFormatter;
use Monolog\LogRecord;
use Monolog\Utils;

/**
 * Writes the trace ids of a record at the root of the JSON object that a JsonFormatter produces. The inner formatter
 * formats the record without the ids, so everything else in the output is its own. Output that is not a JSON object
 * ending in a closing brace is the output of the inner formatter for the original record, with the ids in "extra".
 */
class TraceContextFormatter implements FormatterInterface
{
    public function __construct(private readonly JsonFormatter $inner)
    {
    }

    public function format(LogRecord $record): string
    {
        $ids = [];
        $extra = $record->extra;
        foreach ([TraceContextProcessor::TRACE_ID, TraceContextProcessor::SPAN_ID] as $key) {
            if (isset($extra[$key]) && is_string($extra[$key])) {
                $ids[$key] = $extra[$key];
                unset($extra[$key]);
            }
        }

        if ($ids === []) {
            return $this->inner->format($record);
        }

        return $this->addToRoot($this->inner->format($record->with(extra: $extra)), $ids)
            ?? $this->inner->format($record);
    }

    public function formatBatch(array $records): string
    {
        $lines = array_map($this->formatWithoutNewline(...), $records);

        if ($this->inner->getBatchMode() === JsonFormatter::BATCH_MODE_NEWLINES) {
            return implode("\n", $lines);
        }

        if ($lines === []) {
            return $this->inner->formatBatch([]);
        }

        // a pretty-printed object spans several lines, and its array indents it by one level
        if (str_contains(implode('', $lines), "\n")) {
            $indented = array_map(
                static fn(string $line): string => '    ' . str_replace("\n", "\n    ", $line),
                $lines,
            );

            return "[\n" . implode(",\n", $indented) . "\n]";
        }

        return '[' . implode(',', $lines) . ']';
    }

    /**
     * @param array<string, string> $ids
     */
    private function addToRoot(string $json, array $ids): ?string
    {
        $newline = str_ends_with($json, "\n") ? "\n" : '';
        $object = $newline === '' ? $json : substr($json, 0, -1);
        if (!str_starts_with($object, '{') || !str_ends_with($object, '}')) {
            return null;
        }
        $object = substr($object, 0, -1);

        // pretty print puts the closing brace on a line of its own
        $pretty = str_ends_with($object, "\n");
        if ($pretty) {
            $object = substr($object, 0, -1);
        }

        $separator = str_ends_with($object, '{') ? '' : ',';
        foreach ($ids as $key => $value) {
            $object .= $separator . ($pretty ? "\n    " : '') . Utils::jsonEncode($key) . ($pretty ? ': ' : ':')
                . Utils::jsonEncode($value, null, true);
            $separator = ',';
        }

        return $object . ($pretty ? "\n}" : '}') . $newline;
    }

    private function formatWithoutNewline(LogRecord $record): string
    {
        $line = $this->format($record);

        return str_ends_with($line, "\n") ? substr($line, 0, -1) : $line;
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * Removes the exception messages from a stack trace of the SDK. Only lines recognised as a class name or a
 * frame are kept, because a message can span lines.
 *
 * @internal
 */
class StackTraceRedactor
{
    /** A namespaced class, or a global one named like an error. */
    private const CLASS_PATTERN = '(?:(?:[A-Za-z0-9_\\x80-\\xff]++\\.)++[A-Za-z0-9_\\x80-\\xff]++'
        . '|[A-Za-z0-9_]*(?:Exception|Error))';

    private const FRAME_PATTERN = '~^\\t(?:at \\S+\\((?:[^()\\s]++|Unknown Source)\\)|\\.\\.\\. [0-9]++ more)$~D';

    public static function removeMessages(string $stackTrace): string
    {
        $kept = [];
        foreach (explode("\n", $stackTrace) as $number => $line) {
            if (preg_match(self::FRAME_PATTERN, $line) === 1) {
                $kept[] = $line;
                continue;
            }
            $prefix = $number === 0 ? '' : 'Caused by: ';
            $header = '~^' . $prefix . '(' . self::CLASS_PATTERN . ')(:.*)?$~sD';
            if (preg_match($header, $line, $match) === 1) {
                $kept[] = $prefix . $match[1] . (isset($match[2]) ? ': ' . Placeholder::VALUE : '');
            } elseif ($number === 0) {
                return Placeholder::VALUE;
            }
        }

        return implode("\n", $kept);
    }
}

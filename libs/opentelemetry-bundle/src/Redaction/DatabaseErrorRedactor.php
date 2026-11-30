<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * Removes the values a database repeats in its error messages (record 0027).
 */
class DatabaseErrorRedactor
{
    /**
     * Each pattern replaces a complete echo first, then one whose end is missing.
     */
    private const ECHOES = [
        // everything after the marker is the statement or its parameters
        '~(, query was: |with params ).*+~s' => '$1?',
        '~near \'.*?\' at line ([0-9]++)~s' => 'near \'?\' at line $1',
        '~(syntax to use near )\'(?!\\?\').*+~s' => '$1\'?\'',
        '~Duplicate entry \'.*?\' for key~s' => 'Duplicate entry \'?\' for key',
        '~Duplicate entry \'(?!\\?\').*+~s' => 'Duplicate entry \'?\'',
        '~(Key \\([^\\n]*?\\))=\\([^\\n]*?\\)'
            . '(?=\\.?$| already exists| is not present| is still referenced| conflicts with)~mi' => '$1=(?)',
        '~(Key \\([^\\n]*?\\))=\\((?!\\?\\)).*+~si' => '$1=(?)',
    ];

    /**
     * A quoted value. An apostrophe between two letters, as in "can't", neither opens nor closes it.
     */
    private const QUOTED_PATTERN = '~(?:(?<![A-Za-z])|(?<=\\b[bBnNxX]))\''
        . '(?:[^\'\\\\]++|\\\\.|\'(?=[A-Za-z]))*+(?:\'|\\\\?$)~sD';

    public static function redactEchoes(string $text): string
    {
        foreach (self::ECHOES as $pattern => $replacement) {
            $text = preg_replace($pattern, $replacement, $text);
            if ($text === null) {
                return Placeholder::VALUE;
            }
        }

        return $text;
    }

    public static function redactQuotedValues(string $text): string
    {
        return preg_replace(self::QUOTED_PATTERN, '\'?\'', $text) ?? Placeholder::VALUE;
    }
}

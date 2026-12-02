<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * Replaces the literals of an SQL statement with `?` (record 0027).
 *
 * The statement is read once, left to right: a quote inside a string, a comment or a quoted name must not
 * start a string of its own, or literals after it would be read as SQL and kept.
 *
 * @internal
 */
class SqlRedactor
{
    private const MYSQL_SYSTEMS = ['mysql', 'mariadb'];
    /** Systems that read a backslash as itself, a double quoted text as a name and `#` as no comment. */
    private const STANDARD_SYSTEMS = [
        'postgresql', 'sqlite',
        // the names auto-pdo sends, then those of the semantic conventions
        'mssql', 'oracle', 'db2',
        'microsoft.sql_server', 'oracle.db', 'ibm.db2',
    ];

    /** Bounds the time one statement can take. */
    private const MAX_LENGTH = 32768;

    private const ESCAPED_BODY = '(?:[^\'\\\\]++|\\\\.|\'\')*+(?:\'|\\\\?$)';
    private const STANDARD_BODY = '(?:[^\']++|\'\')*+(?:\'|$)';

    public static function redact(string $sql, ?string $system): string
    {
        $isCut = strlen($sql) > self::MAX_LENGTH;
        if ($isCut) {
            $sql = self::cut($sql);
        }

        $isMysql = in_array($system, self::MYSQL_SYSTEMS, true);
        $isStandard = in_array($system, self::STANDARD_SYSTEMS, true);
        // Without knowing how the database reads a backslash, there is no telling where a string ends.
        if (!$isMysql && !$isStandard && str_contains($sql, '\\')) {
            return Placeholder::VALUE;
        }

        // An unknown system may be any of them: whatever one of them reads as a literal or a comment, goes.
        $redacted = preg_replace_callback(
            self::buildPattern($isMysql, $isStandard),
            static fn(array $match): string => self::replaceToken($match, $isStandard),
            $sql,
        );
        if ($redacted !== null) {
            $redacted = preg_replace('~\\b(IN)\\s*+\\(\\s*+\\?(?:\\s*+,\\s*+\\?)*+\\s*+\\)~i', '$1 (?)', $redacted);
        }

        if ($redacted === null) {
            return Placeholder::VALUE;
        }

        return TokenRedactor::redact($redacted) . ($isCut ? ' [cut]' : '');
    }

    /**
     * A literal that the limit cuts in two has lost its end, so it is replaced up to the end.
     */
    private static function cut(string $sql): string
    {
        $length = self::MAX_LENGTH;
        // not inside a UTF-8 character, which could not be exported
        while ($length > 0 && (ord($sql[$length]) & 0xC0) === 0x80) {
            $length--;
        }

        return substr($sql, 0, $length);
    }

    private static function buildPattern(bool $isMysql, bool $isStandard): string
    {
        $prefix = '(?<![\\w$])(?:[bBnNxX]|_[A-Za-z0-9]++|[uU]&)';
        $stringBody = $isMysql ? self::ESCAPED_BODY : self::STANDARD_BODY;

        $tokens = [
            'comment' => ($isStandard ? '--' : '(?:--|#)') . '[^\\n]*+|/\\*.*?(?:\\*/|$)',
            'escapeString' => '(?<![\\w$])[eE]\'' . self::ESCAPED_BODY,
            'string' => '(?:' . $prefix . ')?\'' . $stringBody,
            'doubleQuoted' => $isMysql
                ? '"(?:[^"\\\\]++|\\\\.|"")*+(?:"|\\\\?$)'
                : '"(?:[^"]++|"")*+(?:"|$)',
            'backtick' => '`(?:[^`]++|``)*+(?:`|$)',
        ];
        if (!$isMysql) {
            $tokens['dollarQuoted'] = '(?<![\\w$])\\$(?<tag>(?:[A-Za-z_]\\w*+)?)\\$.*?(?:\\$\\k<tag>\\$|$)';
        }
        $tokens += [
            'placeholder' => '\\$[0-9]++',
            'hex' => '(?<![\\w$])0(?:[xX][0-9a-fA-F]++|[bB][01]++)',
            'bool' => '(?i:true|false)(?![\\w$\\x80-\\xff])',
            // A word is passed over whole, so the digits of t0 or id_1 are never read as a number. It is not
            // reported as a match: a call of the callback for every word costs most of the time.
            'word' => '[A-Za-z_\\x80-\\xff][\\w$\\x80-\\xff]*+(*SKIP)(*F)',
            'number' => '(?:[0-9]++(?:\\.[0-9]*+)?|\\.[0-9]++)(?:[eE][+-]?[0-9]++)?+(?![A-Za-z_$\\x80-\\xff])',
            'digitWord' => '[0-9][\\w$\\x80-\\xff]*+',
        ];

        $alternatives = [];
        foreach ($tokens as $name => $pattern) {
            $alternatives[] = sprintf('(?<%s>%s)', $name, $pattern);
        }

        return '~' . implode('|', $alternatives) . '~sD';
    }

    /**
     * @param array<array-key, string> $match
     */
    private static function replaceToken(array $match, bool $isStandard): string
    {
        $token = $match[0];
        $is = static fn(string $name): bool => ($match[$name] ?? '') !== '';

        return match (true) {
            $is('comment') => str_starts_with($token, '/*')
                ? '/*?*/'
                : (str_starts_with($token, '#') ? '#?' : '--?'),
            $is('escapeString'), $is('string'), $is('dollarQuoted'), $is('hex'), $is('number') => '?',
            $is('doubleQuoted') => $isStandard && self::isClosed($token, '"') ? $token : '?',
            $is('backtick') => self::isClosed($token, '`') ? $token : '?',
            $is('bool') => '?',
            default => $token,
        };
    }

    private static function isClosed(string $token, string $quote): bool
    {
        return strlen($token) > 1 && substr_count($token, $quote) % 2 === 0;
    }
}

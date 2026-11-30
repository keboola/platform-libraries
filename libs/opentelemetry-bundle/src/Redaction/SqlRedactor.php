<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * Replaces the literals of an SQL statement with `?` (record 0027).
 *
 * The statement is read once, left to right: a quote inside a string, a comment or a quoted name must not
 * start a string of its own, or literals after it would be read as SQL and kept.
 */
class SqlRedactor
{
    private const BACKSLASH_ESCAPE_SYSTEMS = ['mysql', 'mariadb'];
    private const LITERAL_BACKSLASH_SYSTEMS = ['postgresql', 'sqlite', 'mssql', 'oracle', 'db2'];

    private const ESCAPED_BODY = '(?:[^\'\\\\]++|\\\\.|\'\')*+(?:\'|\\\\?$)';
    private const STANDARD_BODY = '(?:[^\']++|\'\')*+(?:\'|$)';

    public static function redact(string $sql, ?string $system): string
    {
        $isMysql = in_array($system, self::BACKSLASH_ESCAPE_SYSTEMS, true);
        // Without knowing how the database reads a backslash, there is no telling where a string ends.
        if (!$isMysql && !in_array($system, self::LITERAL_BACKSLASH_SYSTEMS, true) && str_contains($sql, '\\')) {
            return Placeholder::VALUE;
        }

        $redacted = preg_replace_callback(
            self::buildPattern($isMysql),
            static fn(array $match): string => self::replaceToken($match, $isMysql),
            $sql,
        );
        if ($redacted !== null) {
            $redacted = preg_replace('~\\b(IN)\\s*+\\(\\s*+\\?(?:\\s*+,\\s*+\\?)*+\\s*+\\)~i', '$1 (?)', $redacted);
        }

        return $redacted === null ? Placeholder::VALUE : TokenRedactor::redact($redacted);
    }

    private static function buildPattern(bool $isMysql): string
    {
        $prefix = '(?<![\\w$])(?:[bBnNxX]|_[A-Za-z0-9]++|[uU]&)';
        $stringBody = $isMysql ? self::ESCAPED_BODY : self::STANDARD_BODY;

        $tokens = [
            'comment' => $isMysql ? '(?:--|#)[^\\n]*+|/\\*.*?(?:\\*/|$)' : '--[^\\n]*+|/\\*.*?(?:\\*/|$)',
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
            // a word is consumed whole, so the digits of t0 or id_1 are never read as a number
            'word' => '[A-Za-z_\\x80-\\xff][\\w$\\x80-\\xff]*+',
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
    private static function replaceToken(array $match, bool $isMysql): string
    {
        $token = $match[0];
        $is = static fn(string $name): bool => ($match[$name] ?? '') !== '';

        return match (true) {
            $is('comment') => str_starts_with($token, '/*')
                ? '/*?*/'
                : (str_starts_with($token, '#') ? '#?' : '--?'),
            $is('escapeString'), $is('string'), $is('dollarQuoted'), $is('hex'), $is('number') => '?',
            $is('doubleQuoted') => !$isMysql && self::isClosed($token, '"') ? $token : '?',
            $is('backtick') => self::isClosed($token, '`') ? $token : '?',
            $is('word') => strcasecmp($token, 'true') === 0 || strcasecmp($token, 'false') === 0 ? '?' : $token,
            default => $token,
        };
    }

    private static function isClosed(string $token, string $quote): bool
    {
        return strlen($token) > 1 && substr_count($token, $quote) % 2 === 0;
    }
}

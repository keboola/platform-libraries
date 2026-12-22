<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * URL rules (record 0027). Every method replaces what it cannot process with the placeholder.
 *
 * @internal
 */
class UrlRedactor
{
    /**
     * From `://` (also JSON escaped) to the first character that cannot be part of a URL. A single quote can,
     * so it does not end the match.
     */
    private const URL_IN_TEXT_PATTERN = '~(:\\\\?/\\\\?/)([^\\s<>"`]*+)~';

    private const HOST_AND_PORT_PATTERN = '~^(?:\\[[0-9A-Fa-f:.%]++\\]|[A-Za-z0-9._%\\x80-\\xff-]*+)(?::[0-9]++)?~';

    private const TRAILING_PUNCTUATION_PATTERN = '~[\'")\\]},.;:!]*+$~D';

    /** Levels of relative URLs inside values that are looked into; each level costs one more pass over the URL. */
    private const MAX_NESTED_URL_DEPTH = 3;

    private const SECRET_KEY_FRAGMENTS = [
        'passw', 'secret', 'token', 'authorization', 'signature', 'verifier', 'credential', 'apikey',
        'assertion', 'samlresponse',
    ];

    /** Compared after lower casing and removing `-` and `_`. */
    private const SECRET_KEYS = [
        'auth', 'authcode', 'code', 'devicecode', 'jwt', 'otp', 'pass', 'pwd', 'sig', 'state', 'ticket', 'usercode',
    ];

    /**
     * Reduces every URL in a text to its scheme, host and port.
     */
    public static function redactInText(string $text): string
    {
        if (!str_contains($text, ':/') && !str_contains($text, ':\\/')) {
            return $text;
        }

        return preg_replace_callback(
            self::URL_IN_TEXT_PATTERN,
            static fn(array $match): string => $match[1] . self::reduceToHost(str_replace('\\/', '/', $match[2])),
            $text,
        ) ?? Placeholder::VALUE;
    }

    /**
     * The URL of a request: the path stays; user info, also of a URL inside it, and secret query values go. An
     * absolute URL without a valid host is replaced.
     */
    public static function redactRequestUrl(string $url): string
    {
        $url = preg_replace('~^([A-Za-z][A-Za-z0-9+.-]*+://)[^/?#]*@~', '$1', $url);
        if ($url === null) {
            return Placeholder::VALUE;
        }
        $start = strcspn($url, '?#');
        if ($start < strlen($url)) {
            $url = substr($url, 0, $start) . self::redactPairs(substr($url, $start), self::MAX_NESTED_URL_DEPTH);
        }

        // after the pairs: before them it takes the name of a secret key along, as in `?https://password=pa@ss`
        $url = preg_replace('~(://)[^/?#&]*@~', '$1', $url) ?? Placeholder::VALUE;

        // A raw `/`, `?` or `#` in a password leaves its start where the host belongs. `!== ''` and not `=== null`:
        // parseHost() lets punctuation follow a host, and that would pass `user:` of `user:/rest@host`.
        preg_match('~^[A-Za-z][A-Za-z0-9+.-]*+://([^/?#]*+)~', $url, $match);
        if (isset($match[1]) && (self::parseHost($match[1])[1] ?? null) !== '') {
            return Placeholder::VALUE;
        }

        return $url;
    }

    private static function redactPairs(string $text, int $depth): string
    {
        return preg_replace_callback(
            '~([?&#])([^=&#]*+)=([^&#]*+)~',
            static function (array $match) use ($depth): string {
                $value = self::isSecretKey($match[2])
                    ? Placeholder::VALUE
                    : self::redactValue($match[3], $depth);

                return $match[1] . $match[2] . '=' . $value;
            },
            $text,
        ) ?? Placeholder::VALUE;
    }

    /**
     * A value with `?`, `#` or `&` is a query string, with or without a path before it; a value with `://` is a text.
     * A value that starts with a scheme is a text, and is cut to its host before it is decoded: after the decoding, a
     * space or a quote in a secret would end the cut and leave the rest of the secret.
     */
    private static function redactValue(string $value, int $depth): string
    {
        if (preg_match('~^[A-Za-z][A-Za-z0-9+.-]*+://~', $value) === 1) {
            $value = self::redactInText($value);
        }

        $decoded = rawurldecode($value);
        $hasScheme = str_contains($decoded, '://');
        $startsWithScheme = preg_match('~^[A-Za-z][A-Za-z0-9+.-]*+://~', $decoded) === 1;
        if ($depth > 0 && strpbrk($decoded, '?#&') !== false && !$startsWithScheme) {
            $prefix = str_starts_with($decoded, '/') ? '' : '?';
            $nested = substr(self::redactPairs($prefix . $decoded, $depth - 1), strlen($prefix));
            if ($hasScheme) {
                return self::redactInText($nested);
            }

            return $nested !== $decoded ? $nested : $value;
        }
        if (!$hasScheme) {
            return $value;
        }
        $text = self::redactInText($decoded);

        return $depth > 0 ? self::redactPairs($text, $depth - 1) : $text;
    }

    public static function redactQuery(string $query): string
    {
        $redacted = self::redactRequestUrl('?' . $query);

        return str_starts_with($redacted, '?') ? substr($redacted, 1) : $redacted;
    }

    /**
     * @param string $afterScheme everything that follows `://`
     */
    private static function reduceToHost(string $afterScheme): string
    {
        $host = self::parseHost($afterScheme);
        if ($host === null) {
            return Placeholder::VALUE;
        }
        [$hostAndPort, $rest] = $host;

        // keep the punctuation that closes the sentence around the URL
        preg_match(self::TRAILING_PUNCTUATION_PATTERN, $rest, $trailing);

        return $hostAndPort . ($trailing[0] ?? '');
    }

    /**
     * @return array{string, string}|null the host with its port and what follows it, null if there is no valid host
     */
    private static function parseHost(string $afterScheme): ?array
    {
        $authorityLength = strcspn($afterScheme, "/?#\\ \t\r\n");
        $authority = substr($afterScheme, 0, $authorityLength);
        $userInfoEnd = strrpos($authority, '@');
        if ($userInfoEnd !== false) {
            $authority = substr($authority, $userInfoEnd + 1);
        }

        if (preg_match(self::HOST_AND_PORT_PATTERN, $authority, $match) !== 1) {
            return null;
        }
        $afterHost = substr($authority, strlen($match[0]));
        // e.g. a port that is not a number: the "host" may be a user name or the start of a password
        if (rtrim($afterHost, '\'")]},.;:!') !== '') {
            return null;
        }

        return [$match[0], $afterHost . substr($afterScheme, $authorityLength)];
    }

    private static function isSecretKey(string $key): bool
    {
        $key = str_replace(['-', '_'], '', strtolower(rawurldecode($key)));
        // PHP array syntax: filter[token]
        $segments = preg_split('~[\\[\\]?]+~', $key, -1, PREG_SPLIT_NO_EMPTY);
        if ($segments === false) {
            return true;
        }
        foreach ($segments as $segment) {
            if (in_array($segment, self::SECRET_KEYS, true) || SecretName::isKeyOrSession($segment)) {
                return true;
            }
        }
        foreach (self::SECRET_KEY_FRAGMENTS as $fragment) {
            if (str_contains($key, $fragment)) {
                return true;
            }
        }

        return false;
    }
}

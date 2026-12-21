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
     * Reduces a value that must be an absolute URL to its scheme, host and port.
     */
    public static function toOrigin(string $url): string
    {
        if (preg_match('~^([A-Za-z][A-Za-z0-9+.-]*+://)(.*)$~sD', $url, $match) !== 1) {
            return Placeholder::VALUE;
        }
        $host = self::parseHost($match[2]);

        return $host === null ? Placeholder::VALUE : $match[1] . $host[0];
    }

    /**
     * The URL of the request a service received: the path stays, user info and secret query values go.
     */
    public static function redactRequestUrl(string $url): string
    {
        $url = preg_replace('~^([A-Za-z][A-Za-z0-9+.-]*+://)[^/?#]*@~', '$1', $url);
        if ($url === null) {
            return Placeholder::VALUE;
        }

        return preg_replace_callback(
            '~([?&#])([^=&#]*+)=([^&#]*+)~',
            static function (array $match): string {
                $value = $match[3];
                if (self::isSecretKey($match[2])) {
                    $value = Placeholder::VALUE;
                } elseif (str_contains(rawurldecode($value), '://')) {
                    $value = self::redactInText(rawurldecode($value));
                } else {
                    $decoded = rawurldecode($value);
                    if (strpbrk($decoded, '?#&') !== false) {
                        $nested = self::redactRequestUrl($decoded);
                        if ($nested !== $decoded) {
                            $value = $nested;
                        }
                    }
                }

                return $match[1] . $match[2] . '=' . $value;
            },
            $url,
        ) ?? Placeholder::VALUE;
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
        $segments = preg_split('~[\\[\\]]~', $key, -1, PREG_SPLIT_NO_EMPTY);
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

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * The names of keys and sessions, as query keys and header names use them.
 *
 * @internal
 */
final class SecretName
{
    private const SUFFIXES = ['key', 'keyid', 'sessid', 'session', 'sessionid'];

    /**
     * @param string $name lower case, without `-` and `_`
     */
    public static function isKeyOrSession(string $name): bool
    {
        foreach (self::SUFFIXES as $suffix) {
            if (str_ends_with($name, $suffix)) {
                return true;
            }
        }

        return $name === 'sid';
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * @internal
 */
class TokenRedactor
{
    private const TOKEN_PATTERN = '~kbc_[a-z]{1,8}_[A-Za-z0-9_-]+~';

    public static function redact(string $text): string
    {
        return preg_replace(self::TOKEN_PATTERN, Placeholder::VALUE, $text) ?? Placeholder::VALUE;
    }
}

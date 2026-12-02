<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * @internal
 */
class TokenRedactor
{
    // The second branch is a classic Storage API token (`<id>-<id>-<40>`) or a Manage API token (`<id>-<40>`).
    private const TOKEN_PATTERN = '~kbc_[a-z]{1,8}_[A-Za-z0-9_-]+'
        . '|(?<![A-Za-z0-9])\d+-(?:\d+-)?[A-Za-z0-9]{40}(?![A-Za-z0-9])~';

    public static function redact(string $text): string
    {
        return preg_replace(self::TOKEN_PATTERN, Placeholder::VALUE, $text) ?? Placeholder::VALUE;
    }
}

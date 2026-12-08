<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * @internal
 */
class TokenRedactor
{
    private const PREFIXED = 'kbc_[a-z]{1,8}_[A-Za-z0-9_-]+';
    // A classic Storage API token (`<id>-<id>-<40>`) or a Manage API token (`<id>-<40>`).
    private const NUMBERED = '(?<![A-Za-z0-9])\d+-(?:\d+-)?[A-Za-z0-9]{40}(?![A-Za-z0-9])';

    public static function redact(string $text): string
    {
        return preg_replace('~' . self::PREFIXED . '|' . self::NUMBERED . '~', Placeholder::VALUE, $text)
            ?? Placeholder::VALUE;
    }

    /**
     * Only the prefixed tokens: for the texts that can hold a build tag, which has the shape of a numbered token
     * (record 0042).
     */
    public static function redactPrefixed(string $text): string
    {
        return preg_replace('~' . self::PREFIXED . '~', Placeholder::VALUE, $text) ?? Placeholder::VALUE;
    }
}

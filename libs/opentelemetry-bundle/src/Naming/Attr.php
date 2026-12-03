<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Naming;

/**
 * The names of custom attributes, prefixed with the app name (record 0006).
 */
class Attr
{
    private const FALLBACK_APP_NAME = 'unknown_app';

    private static ?string $appName = null;

    /**
     * The bundle calls this when the kernel boots.
     *
     * @internal
     */
    public static function setAppName(string $appName): void
    {
        self::$appName = $appName;
    }

    /**
     * @return non-empty-string
     */
    public static function app(string $name): string
    {
        return (self::$appName ?? self::FALLBACK_APP_NAME) . '.' . $name;
    }
}

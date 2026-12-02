<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Naming;

use LogicException;

/**
 * The names of custom attributes, prefixed with the app name (record 0006).
 */
class Attr
{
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
        if (self::$appName === null) {
            throw new LogicException(
                'The app name is not known yet: boot a kernel with KeboolaOpenTelemetryBundle first',
            );
        }

        return self::$appName . '.' . $name;
    }
}

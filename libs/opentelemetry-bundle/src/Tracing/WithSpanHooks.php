<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

/**
 * Turns on #[WithSpan] and gives the extension the handlers of the package (record 0011). The extension reads the
 * settings at the first call of each function, so a change at run time is in time for every function that has not
 * run yet. php.ini wins.
 *
 * @internal
 */
class WithSpanHooks
{
    public const ENABLED = 'opentelemetry.attr_hooks_enabled';
    private const PRE_HANDLER = 'opentelemetry.attr_pre_handler_function';
    private const POST_HANDLER = 'opentelemetry.attr_post_handler_function';

    public static function register(): void
    {
        require_once __DIR__ . '/with-span-handlers.php';

        // both or none: each handler needs its pair
        if (get_cfg_var(self::PRE_HANDLER) === false && get_cfg_var(self::POST_HANDLER) === false) {
            ini_set(self::PRE_HANDLER, __NAMESPACE__ . '\\withSpanPre');
            ini_set(self::POST_HANDLER, __NAMESPACE__ . '\\withSpanPost');
        }
        if (get_cfg_var(self::ENABLED) === false) {
            ini_set(self::ENABLED, '1');
        }
    }

    public static function isTurnedOffByPhpIni(): bool
    {
        $value = get_cfg_var(self::ENABLED);

        return $value !== false && !filter_var($value, FILTER_VALIDATE_BOOL);
    }
}

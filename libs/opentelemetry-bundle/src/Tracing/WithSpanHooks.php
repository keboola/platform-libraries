<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\SDK\Common\Configuration\Configuration;
use OpenTelemetry\SDK\Common\Configuration\Variables;

/**
 * Gives the extension the handlers of the package and, with tracing on, turns on #[WithSpan] (record 0011). The
 * extension reads the settings at the first call of each function, so a change at run time is in time for every
 * function that has not run yet. php.ini and php_admin_value win.
 *
 * @internal
 */
class WithSpanHooks
{
    use LogsMessagesTrait;

    public const ENABLED = 'opentelemetry.attr_hooks_enabled';
    private const PRE_HANDLER = 'opentelemetry.attr_pre_handler_function';
    private const POST_HANDLER = 'opentelemetry.attr_post_handler_function';

    public static function register(): void
    {
        require_once __DIR__ . '/with-span-handlers.php';

        $isTracingOn = Configuration::getBoolean(Variables::OTEL_PHP_AUTOLOAD_ENABLED, false);
        $iniValue = get_cfg_var(self::ENABLED);
        // a service that wires its own tracer provider turns the attributes on, without autoload: in php.ini, with -d
        // or with a php_admin_value, which only ini_get() sees
        $areAttributesOn = $isTracingOn || filter_var(ini_get(self::ENABLED), FILTER_VALIDATE_BOOL);

        if ($areAttributesOn && get_cfg_var(self::PRE_HANDLER) === false && get_cfg_var(self::POST_HANDLER) === false) {
            self::setHandlers();
        }
        // The switch of the deployment, without which marked calls would pay for spans that are not recorded.
        // ini_set() fails here only for a php_admin_value, a way to set the switch like php.ini.
        if ($isTracingOn && $iniValue === false) {
            ini_set(self::ENABLED, '1');
        }
    }

    public static function isTurnedOffByPhpIni(): bool
    {
        $value = get_cfg_var(self::ENABLED);

        return $value !== false && !filter_var($value, FILTER_VALIDATE_BOOL);
    }

    // both or none: each handler needs its pair
    private static function setHandlers(): void
    {
        $previous = ini_set(self::PRE_HANDLER, __NAMESPACE__ . '\\withSpanPre');
        if ($previous !== false) {
            if (ini_set(self::POST_HANDLER, __NAMESPACE__ . '\\withSpanPost') !== false) {
                return;
            }
            ini_set(self::PRE_HANDLER, $previous);
        }

        self::logWarning(sprintf(
            'The handlers of #[WithSpan] of the package cannot be set, as php_admin_value sets %s or %s: the package '
                . 'sets neither, and with the handlers of the OpenTelemetry API a marked method that throws can leave '
                . 'its span open',
            self::PRE_HANDLER,
            self::POST_HANDLER,
        ));
    }
}

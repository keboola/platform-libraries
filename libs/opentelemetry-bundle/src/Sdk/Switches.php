<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\SDK\Common\Configuration\Configuration;
use OpenTelemetry\SDK\Common\Configuration\Variables;
use Throwable;

/**
 * The settings of the package, all named KBC_OTEL_*, read from the environment or php.ini (record 0028).
 * Do not use it for a setting of OpenTelemetry: the instrumentations read those with the parser of the SDK, which
 * accepts fewer values.
 *
 * @internal
 */
class Switches
{
    use LogsMessagesTrait;

    private const VALUES = [
        'true' => true,
        'on' => true,
        '1' => true,
        'yes' => true,
        'false' => false,
        'off' => false,
        '0' => false,
        'no' => false,
    ];

    /** @var array<string, true> */
    private static array $warned = [];

    public static function isOn(string $name, bool $default): bool
    {
        return self::get($name, $default) ?? $default;
    }

    /**
     * Null while the setting is unset or has a value that is not a boolean, so that the caller can tell a
     * setting that was not made from one that was.
     */
    public static function get(string $name, ?bool $default = null): ?bool
    {
        $value = self::value($name);
        if ($value === null) {
            return null;
        }
        if ($value === '') {
            self::warnOnce($name, '', 'is empty', $default, ' To set it, quote the value in php.ini.');

            return null;
        }
        $isOn = self::VALUES[strtolower(trim($value))] ?? null;
        if ($isOn !== null) {
            return $isOn;
        }
        self::warnOnce($name, $value, 'is unknown', $default);

        return null;
    }

    /**
     * The value as it is written. Null while the setting is unset or empty in the environment; empty when php.ini
     * has an empty value, which is what php.ini makes of an unquoted off, false or no.
     */
    public static function value(string $name): ?string
    {
        // false for an empty value too
        if (!Configuration::has($name)) {
            return get_cfg_var($name) === '' ? '' : null;
        }

        try {
            return Configuration::getString($name);
        } catch (Throwable) {
            // the SDK reads a php.ini value of "0" as an empty one, and throws on it
            $value = get_cfg_var($name);

            return is_string($value) ? $value : '';
        }
    }

    /**
     * A whole number from 1 to $max, such as a number of seconds.
     */
    public static function positiveInteger(string $name, int $default, int $max): int
    {
        if (!Configuration::has($name)) {
            return $default;
        }

        try {
            $value = trim(Configuration::getString($name));
        } catch (Throwable) {
            $value = get_cfg_var($name);
            $value = is_string($value) ? trim($value) : '';
        }
        if (preg_match('/^\+?[1-9][0-9]{0,15}$/', $value) === 1 && (int) $value <= $max) {
            return (int) $value;
        }
        $key = $name . '=' . $value;
        if (self::isTracingOn() && !isset(self::$warned[$key])) {
            self::$warned[$key] = true;
            self::logWarning(sprintf(
                'The value of %s is not a whole number from 1 to %d, so it is %d, its default.',
                $name,
                $max,
                $default,
            ));
        }

        return $default;
    }

    /**
     * A deployment that leaves tracing off gets no warning about its settings.
     */
    private static function isTracingOn(): bool
    {
        return Configuration::getBoolean(Variables::OTEL_PHP_AUTOLOAD_ENABLED, false);
    }

    private static function warnOnce(
        string $name,
        string $value,
        string $problem,
        ?bool $default,
        string $hint = '',
    ): void {
        if (!self::isTracingOn() || isset(self::$warned[$name . '=' . $value])) {
            return;
        }
        self::$warned[$name . '=' . $value] = true;
        self::logWarning(sprintf(
            'The value of %s %s, so it is %s. Use true/false, on/off, 1/0 or yes/no.%s',
            $name,
            $problem,
            match ($default) {
                null => 'ignored',
                true => 'on, its default',
                false => 'off, its default',
            },
            $hint,
        ));
    }
}

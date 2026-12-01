<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\SDK\Common\Configuration\Configuration;
use Throwable;

/**
 * The on/off settings of the package, all named KBC_OTEL_*, read from the environment or php.ini (record 0028).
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
        // false for an empty value too
        if (!Configuration::has($name)) {
            // what php.ini makes of an unquoted off, false or no
            if (get_cfg_var($name) === '') {
                self::warnOnce($name, '', 'is empty', $default, ' To set it, quote the value in php.ini.');
            }

            return $default;
        }

        try {
            $value = Configuration::getString($name);
        } catch (Throwable) {
            // the SDK reads a php.ini value of "0" as an empty one, and throws on it
            $value = get_cfg_var($name);
            $value = is_string($value) ? $value : '';
        }
        $isOn = self::VALUES[strtolower(trim($value))] ?? null;
        if ($isOn !== null) {
            return $isOn;
        }
        self::warnOnce($name, $value, 'is unknown', $default);

        return $default;
    }

    private static function warnOnce(
        string $name,
        string $value,
        string $problem,
        bool $default,
        string $hint = '',
    ): void {
        if (isset(self::$warned[$name . '=' . $value])) {
            return;
        }
        self::$warned[$name . '=' . $value] = true;
        self::logWarning(sprintf(
            'The value of %s %s, so it is %s, its default. Use true/false, on/off, 1/0 or yes/no.%s',
            $name,
            $problem,
            $default ? 'on' : 'off',
            $hint,
        ));
    }
}

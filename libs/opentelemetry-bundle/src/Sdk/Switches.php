<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\SDK\Common\Configuration\Configuration;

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
            return $default;
        }

        $value = Configuration::getString($name);
        $isOn = self::VALUES[strtolower($value)] ?? null;
        if ($isOn !== null) {
            return $isOn;
        }

        if (!isset(self::$warned[$name . '=' . $value])) {
            self::$warned[$name . '=' . $value] = true;
            self::logWarning(sprintf(
                'The value of %s is unknown, so it is %s, its default. Use true/false, on/off, 1/0 or yes/no.',
                $name,
                $default ? 'on' : 'off',
            ));
        }

        return $default;
    }
}

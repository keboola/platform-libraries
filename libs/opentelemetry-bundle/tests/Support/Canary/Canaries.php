<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use RuntimeException;

/**
 * The canaries that the test planted, in a process that it runs: the environment variable CANARIES holds them.
 */
class Canaries
{
    public static function get(string $label): string
    {
        /** @var array<string, string> $canaries */
        $canaries = json_decode((string) getenv('CANARIES'), true, 512, JSON_THROW_ON_ERROR);

        // an empty value would leave a place without its canary, and the test would pass
        return $canaries[$label] ?? throw new RuntimeException('The test planted no canary ' . $label);
    }
}

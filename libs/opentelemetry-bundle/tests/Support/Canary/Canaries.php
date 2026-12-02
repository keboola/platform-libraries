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
        return self::find(self::all(), $label);
    }

    /**
     * A prefixed token, a classic Storage API token and a Manage API token of one place.
     */
    public static function tokens(string $place): string
    {
        return self::tokensOf(self::all(), $place);
    }

    /**
     * @param array<string, string> $canaries
     */
    public static function tokensOf(array $canaries, string $place): string
    {
        return sprintf(
            'kbc_sapi_%s 578-67319-%s 67319-%s',
            self::find($canaries, $place . '.token'),
            self::find($canaries, $place . '.classic'),
            self::find($canaries, $place . '.manage'),
        );
    }

    /**
     * @return array<string, string>
     */
    private static function all(): array
    {
        /** @var array<string, string> $canaries */
        $canaries = json_decode((string) getenv('CANARIES'), true, 512, JSON_THROW_ON_ERROR);

        return $canaries;
    }

    /**
     * @param array<string, string> $canaries
     */
    private static function find(array $canaries, string $label): string
    {
        // an empty value would leave a place without its canary, and the test would pass
        return $canaries[$label] ?? throw new RuntimeException('The test planted no canary ' . $label);
    }
}

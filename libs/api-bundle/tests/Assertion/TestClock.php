<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

/**
 * The clock of assertion lifetimes, moved by the test.
 */
final class TestClock
{
    public static int $now = 0;

    public static function now(): int
    {
        return self::$now;
    }
}

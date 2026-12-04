<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Keboola\OpenTelemetryBundle\Console\UntracedCommand;

#[UntracedCommand]
class MarkedStaticMethod
{
    public static function run(): int
    {
        return 0;
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Keboola\OpenTelemetryBundle\Console\UntracedCommand;

/**
 * The mark of the class covers every command that its methods define.
 */
#[UntracedCommand]
class MarkedMethodCommands
{
    public function one(): int
    {
        return 0;
    }

    public function two(): int
    {
        return 0;
    }
}

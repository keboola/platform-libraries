<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Keboola\OpenTelemetryBundle\Console\UntracedCommand;

/**
 * Several commands in a class that is not a command, one of them marked.
 */
class MethodCommands
{
    #[UntracedCommand]
    public function daemon(): int
    {
        return 0;
    }

    public function job(): int
    {
        return 0;
    }
}

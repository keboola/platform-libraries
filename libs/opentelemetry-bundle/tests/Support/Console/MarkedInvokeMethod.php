<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Keboola\OpenTelemetryBundle\Console\UntracedCommand;

/**
 * Only the method that Symfony calls has the mark.
 */
class MarkedInvokeMethod
{
    #[UntracedCommand]
    public function __invoke(): int
    {
        return 0;
    }
}

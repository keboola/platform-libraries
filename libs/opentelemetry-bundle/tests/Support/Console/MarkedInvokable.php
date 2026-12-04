<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Keboola\OpenTelemetryBundle\Console\UntracedCommand;

#[UntracedCommand]
class MarkedInvokable
{
    public function __invoke(): int
    {
        return 0;
    }

    /**
     * @return callable(): int a non-static closure, whose $this is the marked object
     */
    public function closure(): callable
    {
        return fn(): int => 0;
    }
}

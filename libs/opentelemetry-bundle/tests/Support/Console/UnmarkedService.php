<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

class UnmarkedService
{
    /**
     * @return callable(): int a non-static closure, whose $this is an unmarked object
     */
    public function closure(): callable
    {
        return fn(): int => 0;
    }
}

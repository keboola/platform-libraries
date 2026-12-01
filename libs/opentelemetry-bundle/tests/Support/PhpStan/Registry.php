<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\PhpStan;

interface Registry
{
    public function has(string $name): bool;
}

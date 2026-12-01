<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\PhpStan;

interface Event
{
    public function getName(): string;
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

class Handler implements HandlerInterface
{
    public function handle(string $message): void
    {
    }
}

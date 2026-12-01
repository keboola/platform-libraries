<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use LogicException;

class CanaryHandler
{
    public function __construct(private readonly Scenario $scenario)
    {
    }

    public function __invoke(CanaryMessage $message): void
    {
        if ($message->secret !== Canaries::get('message.body')) {
            throw new LogicException('The message came without its secret');
        }
        $this->scenario->run();
    }
}

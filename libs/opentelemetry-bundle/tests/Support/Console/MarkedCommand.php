<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Keboola\OpenTelemetryBundle\Console\UntracedCommand;
use Symfony\Component\Console\Command\Command;

#[UntracedCommand]
class MarkedCommand extends Command
{
    public function __construct(string $name = 'app:daemon')
    {
        parent::__construct($name);
        $this->setCode(static fn(): int => 0);
    }
}

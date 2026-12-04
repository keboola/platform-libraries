<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Symfony\Component\Console\Command\Command;

class ImplementsMarkedInterfaceCommand extends Command implements MarkedInterface
{
    public function __construct()
    {
        parent::__construct('app:interface');
        $this->setCode(static fn(): int => 0);
    }
}

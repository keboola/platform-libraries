<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console\AsCommandOnMethods;

use Keboola\OpenTelemetryBundle\Console\UntracedCommand;
use Symfony\Component\Console\Attribute\AsCommand;

/**
 * The mark of the class covers every command that its methods define.
 * `#[AsCommand]` is allowed on a method from Symfony 8.1.
 */
#[UntracedCommand]
class MarkedMethodCommandsService
{
    #[AsCommand(name: 'app:marked-class-one', description: 'A command of a marked class')]
    public function one(): int
    {
        return 0;
    }

    #[AsCommand(name: 'app:marked-class-two', description: 'Another command of a marked class')]
    public function two(): int
    {
        return 0;
    }
}

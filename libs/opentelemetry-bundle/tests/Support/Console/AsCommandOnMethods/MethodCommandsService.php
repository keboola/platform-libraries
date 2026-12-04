<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console\AsCommandOnMethods;

use Keboola\OpenTelemetryBundle\Console\UntracedCommand;
use Symfony\Component\Console\Attribute\AsCommand;

/**
 * Several commands in a class that is not a command, one of them marked.
 * `#[AsCommand]` is allowed on a method from Symfony 8.1.
 */
class MethodCommandsService
{
    #[AsCommand(name: 'app:method-daemon|app:method-alias', description: 'A marked command of a method')]
    #[UntracedCommand]
    public function daemon(): int
    {
        return 0;
    }

    #[AsCommand(name: 'app:method-job', description: 'A command of a method without the mark')]
    public function job(): int
    {
        return 0;
    }
}

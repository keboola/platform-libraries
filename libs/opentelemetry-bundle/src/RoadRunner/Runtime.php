<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\RoadRunner;

use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\Runtime\RunnerInterface;
use Symfony\Component\Runtime\SymfonyRuntime;

/**
 * The runtime of a Symfony application served by RoadRunner (record 0018).
 *
 * Based on runtime/roadrunner-symfony-nyholm 1.0.0, Copyright (c) Tobias Nyholm, MIT license.
 */
class Runtime extends SymfonyRuntime
{
    public function getRunner(?object $application): RunnerInterface
    {
        if ($application instanceof HttpKernelInterface) {
            return new Runner($application);
        }

        return parent::getRunner($application);
    }
}

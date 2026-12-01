<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Service;

use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\Runtime\RunnerInterface;
use Symfony\Component\Runtime\SymfonyRuntime;

/**
 * The runtime that a service has of its own. It knows nothing about telemetry.
 */
class Runtime extends SymfonyRuntime
{
    public function getRunner(?object $application): RunnerInterface
    {
        if (!$application instanceof HttpKernelInterface) {
            return parent::getRunner($application);
        }

        return getenv('TEST_RUNNER') === 'http-worker'
            ? new HttpWorkerRunner($application)
            : new Psr7Runner($application, getenv('TEST_RUNNER') === 'flushing');
    }
}

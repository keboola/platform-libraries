<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Symfony\Bundle\FrameworkBundle\Console\Application;

/**
 * The application of a kernel that does work of its own around the one of Symfony Console.
 */
class KernelServiceApplication extends Application
{
    use RunsServiceWork;
}

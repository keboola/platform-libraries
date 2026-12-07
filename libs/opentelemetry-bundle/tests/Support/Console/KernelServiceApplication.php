<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\HttpKernel\KernelInterface;

/**
 * The application of a kernel that does work of its own around the one of Symfony Console: a lock, and optionally a
 * command that it runs itself before the one that was asked for.
 */
class KernelServiceApplication extends Application
{
    public function __construct(KernelInterface $kernel, private readonly bool $runsCheck = false)
    {
        parent::__construct($kernel);
    }

    public function doRun(InputInterface $input, OutputInterface $output): int
    {
        ServiceApplication::query('lock acquire');
        if ($this->runsCheck) {
            $this->find('app:check')->run(new ArrayInput([]), new NullOutput());
        }
        try {
            return parent::doRun($input, $output);
        } finally {
            ServiceApplication::query('lock release');
        }
    }
}

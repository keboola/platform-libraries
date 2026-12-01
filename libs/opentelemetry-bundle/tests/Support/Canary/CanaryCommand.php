<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;

class CanaryCommand extends Command
{
    public function __construct(private readonly Scenario $scenario)
    {
        parent::__construct('app:canary');
        $this->addOption('password', null, InputOption::VALUE_REQUIRED);
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $this->scenario->run();
    }
}

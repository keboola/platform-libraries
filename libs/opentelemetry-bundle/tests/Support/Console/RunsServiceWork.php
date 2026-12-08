<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Closure;
use RuntimeException;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;

/**
 * The work of an application around the one of Symfony Console, as a service does with a run lock.
 */
trait RunsServiceWork
{
    public bool $isLockHeld = false;
    public bool $isReleaseFailing = false;
    /** a code that doRun() returns whatever the command returned */
    public ?int $lateCode = null;
    /** what the application runs in doRun(), before the command that was asked for */
    public ?Closure $beforeCommand = null;
    /** what the application runs in doRunCommand(), before the command that was asked for */
    public ?Closure $beforeRunCommand = null;
    /** what the application does after the command, in doRun() */
    public ?Closure $afterCommand = null;
    /** the code of the exception of a failed release of the lock */
    public int $releaseCode = 0;

    protected function doRunCommand(Command $command, InputInterface $input, OutputInterface $output): int
    {
        if ($this->beforeRunCommand !== null && $command->getName() === 'app:report') {
            ($this->beforeRunCommand)();
        }

        return parent::doRunCommand($command, $input, $output);
    }

    public function doRun(InputInterface $input, OutputInterface $output): int
    {
        ServiceApplication::query('lock acquire');
        if ($this->isLockHeld) {
            throw new RuntimeException('lock is held');
        }
        if ($this->beforeCommand !== null) {
            ($this->beforeCommand)();
        }
        try {
            $exitCode = parent::doRun($input, $output);
        } finally {
            ServiceApplication::query('lock release');
        }
        if ($this->afterCommand !== null) {
            ($this->afterCommand)();
        }
        if ($this->isReleaseFailing) {
            throw new RuntimeException('lock release failed', $this->releaseCode);
        }

        return $this->lateCode ?? $exitCode;
    }
}

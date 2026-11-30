<?php

declare(strict_types=1);

// Runs a console command of an application with the console tracer. Arguments: the autoloader; TEST_SCENARIO
// selects what happens.
require $argv[1];

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use OpenTelemetry\API\Globals;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Command\SignalableCommandInterface;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\Console\Event\ConsoleSignalEvent;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;

$scenario = (string) getenv('TEST_SCENARIO');
if (str_contains($scenario, 'contrib')) {
    require __DIR__ . '/contrib-console-hook.php';
}
$tracer = Globals::tracerProvider()->getTracer('test');

$work = static function () use ($scenario, $tracer): int {
    $tracer->spanBuilder('finished step')->startSpan()->end();
    $signal = match (true) {
        str_contains($scenario, 'sigterm') => SIGTERM,
        str_contains($scenario, 'sigusr1') => SIGUSR1,
        default => null,
    };
    if ($signal !== null) {
        $step = $tracer->spanBuilder('open step')->startSpan();
        $step->activate();
        posix_kill((int) getmypid(), $signal);
        // the handler runs between two statements, so the lines below run only when it let the command go on
        usleep(1000);
        $step->end();
    }

    return 0;
};

if (str_contains($scenario, 'handled')) {
    $command = new class ($work) extends Command implements SignalableCommandInterface {
        /**
         * @param Closure(): int $work
         */
        public function __construct(private readonly Closure $work)
        {
            parent::__construct('app:report');
            $this->setCode(fn(): int => ($this->work)());
        }

        /**
         * @return list<int>
         */
        public function getSubscribedSignals(): array
        {
            return [SIGTERM];
        }

        // without a parameter type: its signature differs between the versions of Symfony
        public function handleSignal(int $signal, int|false $previousExitCode = 0): int|false
        {
            return false;
        }
    };
} else {
    $command = new Command(str_contains($scenario, 'daemon') ? 'messenger:consume' : 'app:report');
    $command->setCode($work);
}

$inner = null;
if (str_contains($scenario, 'nested')) {
    // the signal reaches the process while a command that the traced one runs is working
    $inner = new Command('app:inner');
    $inner->setCode($work);
    $command = $outer = new Command('app:report');
    $outer->setCode(static fn(): int => (int) $outer->getApplication()?->run(
        new ArrayInput(['command' => 'app:inner']),
        new NullOutput(),
    ));
}

$dispatcher = new EventDispatcher();
$dispatcher->addSubscriber(new ConsoleTracer(Globals::tracerProvider()));
if (str_contains($scenario, 'ignored')) {
    $dispatcher->addListener(ConsoleEvents::SIGNAL, static fn(ConsoleSignalEvent $event) => $event->abortExit());
}
$application = new Application();
$application->setDispatcher($dispatcher);
$application->setAutoExit(false);
$application->addCommands(array_filter([$command, $inner]));

$processSpan = null;
if (str_contains($scenario, 'process')) {
    $processSpan = $tracer->spanBuilder('process')->startSpan();
    $processSpan->activate();
}

exit($application->run(new ArrayInput(['command' => (string) $command->getName()]), new NullOutput()));

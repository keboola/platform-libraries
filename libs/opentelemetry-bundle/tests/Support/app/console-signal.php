<?php

declare(strict_types=1);

// A console command that gets SIGTERM, with the console tracer unless TEST_TRACER is "off". Arguments: the
// autoloader; TEST_SCENARIO selects who handles the signal. Prints "went on" when the command outlives it.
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

$command = new class ($scenario) extends Command implements SignalableCommandInterface {
    public function __construct(private readonly string $scenario)
    {
        parent::__construct('app:report');
        $this->setCode(function (): int {
            if (str_contains($this->scenario, 'nested')) {
                $input = new ArrayInput(['command' => 'app:inner']);

                return (int) $this->getApplication()?->run($input, new NullOutput());
            }
            posix_kill((int) getmypid(), SIGTERM);
            usleep(1000);
            echo "went on\n";

            return 0;
        });
    }

    /**
     * @return list<int>
     */
    public function getSubscribedSignals(): array
    {
        return str_contains($this->scenario, 'handleSignal') || str_contains($this->scenario, 'nested')
            ? [SIGTERM]
            : [];
    }

    public function handleSignal(int $signal, int|false $previousExitCode = 0): int|false
    {
        if (str_contains($this->scenario, 'exits')) {
            exit(5);
        }

        return match (true) {
            str_contains($this->scenario, 'returns false') => false,
            str_contains($this->scenario, 'nested') => 7,
            default => 6,
        };
    }
};
$inner = new Command('app:inner');
$inner->setCode(static function (): int {
    posix_kill((int) getmypid(), SIGTERM);
    usleep(1000);
    echo "went on\n";

    return 0;
});

$dispatcher = new EventDispatcher();
if (getenv('TEST_TRACER') !== 'off') {
    $dispatcher->addSubscriber(new ConsoleTracer(Globals::tracerProvider()));
}
if (str_contains($scenario, 'listener')) {
    $dispatcher->addListener(ConsoleEvents::SIGNAL, static fn(ConsoleSignalEvent $event) => $event->setExitCode(4));
}
$application = new Application();
$application->setDispatcher($dispatcher);
$application->setAutoExit(false);
$application->addCommands([$command, $inner]);
if (str_contains($scenario, 'nothing dispatched')) {
    $application->setSignalsToDispatchEvent();
}
if (str_contains($scenario, 'other signal dispatched')) {
    $application->setSignalsToDispatchEvent(SIGUSR1);
}
if (str_contains($scenario, 'registry handler')) {
    $application->getSignalRegistry()->register(SIGTERM, static function (): void {
        exit(9);
    });
}

exit($application->run(new ArrayInput(['command' => 'app:report']), new NullOutput()));

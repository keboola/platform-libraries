<?php

declare(strict_types=1);

// Runs a console command of an application with the console tracer. Arguments: the autoloader; TEST_SCENARIO
// selects what happens.
require $argv[1];

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedCommand;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Command as TracedWork;
use Keboola\OpenTelemetryBundle\Tracing\Spans;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\Context;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Command\SignalableCommandInterface;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\Console\Event\ConsoleSignalEvent;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\ErrorHandler\Debug;
use Symfony\Component\EventDispatcher\EventDispatcher;

$scenario = (string) getenv('TEST_SCENARIO');
if (str_contains($scenario, 'debug')) {
    // as the kernel of a Symfony application does in debug mode: assertions on, and every notice is thrown
    Debug::enable();
}
if (str_contains($scenario, 'contrib')) {
    require __DIR__ . '/contrib-console-hook.php';
}
$tracer = Globals::tracerProvider()->getTracer('test');
// as the instrumentations of contrib do: without the check that Context::activate() adds while assertions are on
$activate = static fn(SpanInterface $span) => Context::storage()->attach($span->storeInContext(Context::getCurrent()));

$work = static function () use ($scenario, $tracer, $activate): int {
    $tracer->spanBuilder('finished step')->startSpan()->end();
    if (str_contains($scenario, 'leak')) {
        $activate($tracer->spanBuilder('leaked step')->startSpan());
    }
    if (str_contains($scenario, 'exit')) {
        $activate($tracer->spanBuilder('open step')->startSpan());
        exit(4);
    }
    $signal = match (true) {
        str_contains($scenario, 'sigterm') => SIGTERM,
        str_contains($scenario, 'sigusr1') => SIGUSR1,
        default => null,
    };
    if ($signal !== null) {
        $step = $tracer->spanBuilder('open step')->startSpan();
        $scope = $activate($step);
        if (str_contains($scenario, 'traced')) {
            (new TracedWork())->traced('signal that the command survives');
        } else {
            posix_kill((int) getmypid(), $signal);
        }
        // the handler runs between two statements, so the lines below run only when it let the command go on
        usleep(1000);
        if (str_contains($scenario, 'twosignals')) {
            posix_kill((int) getmypid(), SIGUSR2);
            usleep(1000);
        }
        if (str_contains($scenario, 'walksoff')) {
            exit(0);
        }
        if (str_contains($scenario, 'crashes')) {
            ini_set('memory_limit', '32M');
            echo str_repeat('x', 64 * 1024 * 1024);
        }
        $scope->detach();
        $step->end();
    }

    return str_contains($scenario, 'failing') ? 3 : 0;
};
if (str_contains($scenario, 'traced')) {
    Spans::traceMethod(TracedWork::class, 'traced', static fn(): array => ['name' => 'traced work']);
}

if (str_contains($scenario, 'handled')) {
    $command = new class ($work, $scenario) extends Command implements SignalableCommandInterface {
        /**
         * @param Closure(): int $work
         */
        public function __construct(private readonly Closure $work, private readonly string $scenario)
        {
            parent::__construct('app:report');
            $this->setCode(fn(): int => ($this->work)());
        }

        /**
         * @return list<int>
         */
        public function getSubscribedSignals(): array
        {
            return str_contains($this->scenario, 'twosignals') ? [SIGTERM, SIGUSR2] : [SIGTERM];
        }

        // without a parameter type: its signature differs between the versions of Symfony
        public function handleSignal(int $signal, int|false $previousExitCode = 0): int|false
        {
            if (str_contains($this->scenario, 'twosignals') && $signal === SIGUSR2) {
                exit(0);
            }
            if (str_contains($this->scenario, 'throws')) {
                throw new RuntimeException('interrupted');
            }
            if (str_contains($this->scenario, 'dies')) {
                // as a handleSignal() that calls the one of a base command first
                if (str_contains($this->scenario, 'inherited')) {
                    $ofBase = (new class extends Command implements SignalableCommandInterface {
                        /**
                         * @return list<int>
                         */
                        public function getSubscribedSignals(): array
                        {
                            return [];
                        }

                        public function handleSignal(int $signal, int|false $previousExitCode = 0): int|false
                        {
                            return false;
                        }
                    })->handleSignal($signal);
                }
                exit(0);
            }

            return match (true) {
                str_contains($this->scenario, 'returns0') => 0,
                str_contains($this->scenario, 'returns3') => 3,
                default => false,
            };
        }
    };
} else {
    // a command of the list, or one that has the attribute
    $command = str_contains($scenario, 'marked')
        ? new MarkedCommand()
        : new Command(str_contains($scenario, 'daemon') ? 'messenger:consume' : 'app:report');
    $command->setCode($work);
}

$inner = null;
if (str_contains($scenario, 'nested')) {
    // the signal reaches the process while a command that the traced one runs is working
    $inner = new Command('app:inner');
    $inner->setCode($work);
    $command = $outer = str_contains($scenario, 'marked')
        ? new MarkedCommand()
        : new Command(str_contains($scenario, 'daemon') ? 'messenger:consume' : 'app:report');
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
if (str_contains($scenario, 'setcode')) {
    $dispatcher->addListener(ConsoleEvents::SIGNAL, static fn(ConsoleSignalEvent $event) => $event->setExitCode(3));
}
if (str_contains($scenario, 'quitting')) {
    $dispatcher->addListener(ConsoleEvents::SIGNAL, static function (): void {
        exit(0);
    });
}
// as the application of FrameworkBundle does, which overrides doRun() and calls the one of Symfony Console
$application = str_contains($scenario, 'framework') ? new class extends Application {
    public function doRun(InputInterface $input, OutputInterface $output): int
    {
        return parent::doRun($input, $output);
    }
} : new Application();
$application->setDispatcher($dispatcher);
if (str_contains($scenario, 'unsubscribed')) {
    $application->setSignalsToDispatchEvent();
}
if (str_contains($scenario, 'twosignals')) {
    $application->setSignalsToDispatchEvent(SIGTERM);
}
$application->setAutoExit(str_contains($scenario, 'selfending'));
$application->addCommands(array_filter([$command, $inner]));

$processSpan = null;
if (str_contains($scenario, 'process')) {
    $processSpan = $tracer->spanBuilder('process')->startSpan();
    $activate($processSpan);
}

exit($application->run(new ArrayInput(['command' => (string) $command->getName()]), new NullOutput()));

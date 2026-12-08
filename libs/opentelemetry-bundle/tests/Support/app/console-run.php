<?php

declare(strict_types=1);

// Runs a console command of an application that has its own doRun(), as a service does. Arguments: the autoloader;
// TEST_SCENARIO selects what happens.
require $argv[1];

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use Keboola\OpenTelemetryBundle\Log\TraceContextProcessor;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\KernelServiceApplication;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedCommand;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\ServiceApplication;
use Keboola\OpenTelemetryBundle\Tests\Unit\Console\ConsoleTestKernel;
use Monolog\Level;
use Monolog\LogRecord;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\Console\Event\ConsoleCommandEvent;
use Symfony\Component\Console\Event\ConsoleTerminateEvent;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\Console\SingleCommandApplication;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\Filesystem\Filesystem;

$scenario = (string) getenv('TEST_SCENARIO');
if (str_contains($scenario, 'contrib')) {
    require __DIR__ . '/contrib-console-hook.php';
}
$tracer = Globals::tracerProvider()->getTracer('test');
$unit = static function (string $name) use ($tracer): void {
    assert($name !== '');
    $tracer->spanBuilder($name)->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
};
$internal = static function (string $name) use ($tracer): void {
    assert($name !== '');
    $tracer->spanBuilder($name)->startSpan()->end();
};

/** @var array<string, array<mixed>> $logged the extra of a log record that is written at each point */
$logged = [];
$log = static function (string $point) use (&$logged): void {
    $record = new LogRecord(new DateTimeImmutable(), 'app', Level::Info, $point);
    $logged[$point] = (new TraceContextProcessor())($record)->extra;
};

/** @var Application|null $application the one that is made below */
$application = null;
$work = static function () use ($scenario, $unit, $internal, $tracer, $log, &$application): int {
    $unit('command work');
    if (str_contains($scenario, 'logprobe')) {
        $log('command');
        $span = $tracer->spanBuilder('job')->setSpanKind(SpanKind::KIND_SERVER)->startSpan();
        $scope = $span->activate();
        $log('job');
        $scope->detach();
        $span->end();
    }
    if (str_contains($scenario, 'failedcall')) {
        $tracer->spanBuilder('failed call')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR, 'down')
            ->end();
    }
    if (str_contains($scenario, 'units')) {
        // the units of a daemon: their root spans are not client spans, so the filter of record 0043 keeps them
        $internal('unit 1');
        $internal('unit 2');
    }
    if (str_contains($scenario, 'serverunit')) {
        // the units of a daemon that are a SERVER span each, with work of their own
        foreach (['job 1', 'job 2'] as $job) {
            $span = $tracer->spanBuilder($job)->setSpanKind(SpanKind::KIND_SERVER)->startSpan();
            $scope = $span->activate();
            $internal($job . ' step');
            $unit($job . ' query');
            $scope->detach();
            $span->end();
        }
    }
    if (str_contains($scenario, 'clientprobe')) {
        // whether the SDK starts a client span here, and so sends a traceparent with the call
        $probe = $tracer->spanBuilder('probe call')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan();
        $probe->end();
        fwrite(STDOUT, json_encode(['client' => $probe->getContext()->isValid()], JSON_THROW_ON_ERROR));
    }
    if (str_contains($scenario, 'sigterm')) {
        posix_kill((int) getmypid(), SIGTERM);
        // the handler runs between two statements
        usleep(1000);
    }

    if (str_contains($scenario, 'helperin')) {
        // a command that runs another command before it handles an error
        assert($application instanceof Application);
        $application->find('app:check')->run(new ArrayInput([]), new NullOutput());
    }

    if (str_contains($scenario, 'rendersitself')) {
        // a command that prints an error that it handled, and goes on
        assert($application instanceof Application);
        $application->renderThrowable(new RuntimeException('handled and printed'), new NullOutput());
    }

    if (str_contains($scenario, 'throwing')) {
        throw new RuntimeException('command failed');
    }

    return str_contains($scenario, 'failing') ? 3 : 0;
};

if (str_contains($scenario, 'single')) {
    // an application of its own that Symfony makes, with no event dispatcher
    $single = new SingleCommandApplication();
    $single->setCode($work);
    $single->setAutoExit(false);

    exit($single->run(new ArrayInput([]), new NullOutput()));
}

$command = str_contains($scenario, 'untraced') ? new MarkedCommand('app:report') : new Command('app:report');
$command->setCode($work);

$isKernelApplication = str_contains($scenario, 'kernelapp');
if ($isKernelApplication) {
    // an application of FrameworkBundle, whose event dispatcher is the one of the container
    $directory = sys_get_temp_dir() . '/' . uniqid('otel-bundle-run-', true);
    (new Filesystem())->mkdir($directory);
    register_shutdown_function(static fn() => (new Filesystem())->remove($directory));
    $kernel = new ConsoleTestKernel(['app_name' => 'my-app'], $directory);
    $kernel->boot();
    $application = new KernelServiceApplication($kernel);
} else {
    $application = new ServiceApplication();
}
$application->isLockHeld = str_contains($scenario, 'locked');
$application->isReleaseFailing = str_contains($scenario, 'releasefails');
$application->lateCode = str_contains($scenario, 'latecode') ? 2 : null;
$application->releaseCode = match (true) {
    str_contains($scenario, 'code300') => 300,
    str_contains($scenario, 'code3') => 3,
    default => 0,
};
if (str_contains($scenario, 'afterwork')) {
    // work of the service after the command, which has no client call in it
    $application->afterCommand = static fn() => $internal('after work');
}
if (str_contains($scenario, 'logprobe')) {
    $application->beforeCommand = static fn() => $log('before');
    $application->afterCommand = static fn() => $log('after');
}
// a command that the application runs itself before the one that was asked for
$check = new Command('app:check');
$check->setCode(static function () use ($unit): int {
    $unit('check work');

    return 0;
});
if (str_contains($scenario, 'precommand')) {
    $application->beforeCommand = str_contains($scenario, 'detached')
        // a command that the application made, and did not add to itself
        ? static fn(): int => $check->run(new ArrayInput([]), new NullOutput())
        : static fn(): int => $application->find('app:check')->run(new ArrayInput([]), new NullOutput());
}
$runCheck = static fn(): int => $application->find('app:check')->run(new ArrayInput([]), new NullOutput());
if (str_contains($scenario, 'override')) {
    // a service that does work before each command in its own doRunCommand()
    $application->beforeRunCommand = $runCheck;
}
if (str_contains($scenario, 'viaapp')) {
    // a helper that is a command of another application, which runs it with run()
    $helperApplication = new Application();
    $helperApplication->setAutoExit(false);
    $helperApplication->addCommands([$check]);
    $application->beforeCommand = static fn(): int => $helperApplication->run(
        new ArrayInput(['command' => 'app:check']),
        new NullOutput(),
    );
}
$inner = null;
if (str_contains($scenario, 'evict')) {
    // a daemon that runs untraced commands one after another with the same application
    $inner = new MarkedCommand('app:inner');
    $inner->setCode(static fn(): int => 0);
    $command->setCode(static function () use ($application): int {
        for ($i = 0; $i < DroppedTraces::LIMIT + 10; $i++) {
            $application->run(new ArrayInput(['command' => 'app:inner']), new NullOutput());
        }

        return 0;
    });
}
if (str_contains($scenario, 'nested')) {  // also nestedfind
    $inner = new Command('app:inner');
    $inner->setCode(static function () use ($unit): int {
        $unit('inner work');

        return 0;
    });
    $command->setCode(static function () use ($application, $unit, $scenario): int {
        $unit('command work');
        $input = new ArrayInput(['command' => 'app:inner']);
        // a command that another one runs without a new run of the application
        if (str_contains($scenario, 'nestedfind')) {
            return $application->find('app:inner')->run($input, new NullOutput());
        }

        return $application->run($input, new NullOutput());
    });
}

$dispatcher = new EventDispatcher();
if (!str_contains($scenario, 'notracer') && !$isKernelApplication) {
    $dispatcher->addSubscriber(new ConsoleTracer(Globals::tracerProvider()));
}
if (str_contains($scenario, 'termhigh')) {
    // a listener that fails before the console tracer sees the end of the command
    $dispatcher->addListener(ConsoleEvents::TERMINATE, static function (): void {
        throw new RuntimeException('terminate listener failed');
    }, 2000);
}
if (str_contains($scenario, 'errorthrows')) {
    $dispatcher->addListener(ConsoleEvents::ERROR, static function (): void {
        throw new LogicException('error listener failed');
    });
}
if (str_contains($scenario, 'disabled')) {
    // a listener that disables the command, which never runs
    $dispatcher->addListener(ConsoleEvents::COMMAND, static function (ConsoleCommandEvent $event): void {
        $event->disableCommand();
    });
}
if (str_contains($scenario, 'cmdlistener')) {
    // a listener of the command event that runs before the console tracer
    $isHelperDone = false;
    $dispatcher->addListener(ConsoleEvents::COMMAND, static function () use (&$isHelperDone, $runCheck): void {
        if (!$isHelperDone) {
            $isHelperDone = true;
            $runCheck();
        }
    }, 2000);
}
$application->setDispatcher($dispatcher);
$application->setAutoExit(str_contains($scenario, 'autoexit'));
$application->addCommands(array_filter([$command, $inner, str_contains($scenario, 'detached') ? null : $check]));

// the version option ends doRun() before a command is chosen
$input = match (true) {
    str_contains($scenario, 'version') => new ArrayInput(['--version' => true]),
    str_contains($scenario, 'unknown') => new ArrayInput(['command' => 'nope']),
    default => new ArrayInput(['command' => 'app:report']),
};

if (str_contains($scenario, 'staleterminate')) {
    // a listener that throws before the console tracer ends the command, once
    $second = new Command('app:second');
    $second->setCode(static function () use ($unit): int {
        $unit('second work');

        return 0;
    });
    $application->addCommands([$second]);
    $dispatcher->addListener(ConsoleEvents::TERMINATE, static function (ConsoleTerminateEvent $event): void {
        if ($event->getCommand()?->getName() === 'app:report') {
            throw new RuntimeException('terminate listener failed');
        }
    });
    $application->run($input, new NullOutput());
    $input = new ArrayInput(['command' => 'app:second']);
}

// an exception that no one catches ends the process with 255, which the script turns into 1
$application->setCatchExceptions(!str_contains($scenario, 'uncaught'));
try {
    $code = $application->run($input, new NullOutput());
} catch (Throwable) {
    $code = 1;
}

if (str_contains($scenario, 'logprobe')) {
    fwrite(STDOUT, json_encode($logged, JSON_THROW_ON_ERROR));
}

exit($code);

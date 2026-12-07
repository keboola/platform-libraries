<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use Keboola\OpenTelemetryBundle\Sdk\ShutdownSpanCloser;
use Keboola\OpenTelemetryBundle\Sdk\Switches;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\ReadableSpanInterface;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Command\SignalableCommandInterface;
use Symfony\Component\Console\SingleCommandApplication;
use Throwable;

use function OpenTelemetry\Instrumentation\hook;

/**
 * The span that starts at `Application::run()`, so that what an application does before and after the `doRun()` of
 * Symfony Console is part of the trace of the command. The console tracer makes it the root of the command at the
 * `console.command` event (record 0044).
 *
 * @internal
 */
final class ConsoleRunSpan
{
    private const PROVISIONAL_NAME = 'console';

    /** @var list<ProvisionalSpan|null> one entry for each run() that is under way, null where none was started */
    private static array $runs = [];

    /** the stop signal of the last signal event of a traced command */
    private static ?int $arrivedSignal = null;

    public static function register(): void
    {
        if (!function_exists('OpenTelemetry\Instrumentation\hook')) {
            return;
        }

        hook(
            Application::class,
            'run',
            pre: static function (): void {
                self::start();
            },
            post: static function ($application, $params, $returnValue, $exception): void {
                self::finish(
                    is_int($returnValue) ? $returnValue : null,
                    $exception instanceof Throwable ? $exception : null,
                );
            },
        );
        hook(
            Application::class,
            'doRunCommand',
            pre: static function ($application, $params): void {
                $command = is_array($params) ? ($params[0] ?? null) : null;
                if ($command instanceof Command) {
                    self::commandIsNext($command);
                }
            },
            // a listener can disable the command, and then its run() never comes
            post: static function ($application, $params): void {
                $command = is_array($params) ? ($params[0] ?? null) : null;
                if ($command instanceof Command) {
                    self::commandIsOver($command);
                }
            },
        );
        hook(
            Command::class,
            'run',
            pre: static function ($command): void {
                if ($command instanceof Command) {
                    self::commandStarted($command);
                }
            },
            post: static function ($command, $params, $returnValue, $exception): void {
                if ($command instanceof Command) {
                    self::commandEnded(
                        $command,
                        is_int($returnValue) ? $returnValue : null,
                        $exception instanceof Throwable ? $exception : null,
                    );
                }
            },
        );
        hook(
            SignalableCommandInterface::class,
            'handleSignal',
            post: static function ($command, $params, $returnValue, $exception): void {
                // no value and no exception: exit() ends the process here, and no event follows
                if ($returnValue === null && $exception === null) {
                    self::exitedOnSignal(is_array($params) ? ($params[0] ?? null) : null);
                }
            },
        );
        hook(Application::class, 'renderThrowable', pre: static function ($application, $params): void {
            $error = is_array($params) ? ($params[0] ?? null) : null;
            if ($error instanceof Throwable) {
                self::rendered($error);
            }
        });
    }

    public static function signalArrived(?int $signal): void
    {
        self::$arrivedSignal = $signal;
    }

    /**
     * The span of the run that is under way, once: the console tracer takes it for the root of its command.
     */
    public static function claim(): ?ProvisionalSpan
    {
        $run = self::unclaimed();
        if ($run !== null) {
            $run->isClaimed = true;
        }

        return $run;
    }

    public static function reset(): void
    {
        self::$runs = [];
        self::$arrivedSignal = null;
    }

    // Symfony gives some signals to handleSignal() without a signal event: those mark nothing
    private static function exitedOnSignal(mixed $signal): void
    {
        if (self::$arrivedSignal !== null && self::$arrivedSignal === $signal) {
            ShutdownSpanCloser::failOpenSpans('terminated by signal ' . $signal);
        }
    }

    private static function unclaimed(): ?ProvisionalSpan
    {
        foreach (self::$runs as $run) {
            if ($run !== null && !$run->isClaimed && !$run->isFinished) {
                return $run;
            }
        }

        return null;
    }

    /**
     * The application is about to run the command that was asked for. Only that command can decide the span of the
     * run: a command that is run by anything else, in doRun(), in an override of doRunCommand(), in a listener of the
     * command event, or by another application, is part of the run of the command that follows. The innermost run() is
     * the one that doRunCommand() belongs to, and a run() that starts under the span of another has no span of its own.
     */
    private static function commandIsNext(Command $command): void
    {
        $run = self::$runs === [] ? null : self::$runs[array_key_last(self::$runs)];
        if ($run !== null && !$run->isClaimed && !$run->isFinished) {
            $run->nextCommand = $command;
        }
    }

    /**
     * The command that was asked for, when nothing took over the span of its run: the application has no console
     * tracer, so the command is untraced unless the switch is on. The tracer takes the span at the command event,
     * which comes before run() of the command.
     */
    private static function commandStarted(Command $command): void
    {
        $run = self::unclaimed();
        if ($run === null || $run->nextCommand !== $command) {
            return;
        }

        try {
            $run->isClaimed = true;
            $run->bareCommand = $command;
            if (self::switch() === true) {
                // the name of a single command application is the path of the script
                $isSingle = $command instanceof SingleCommandApplication;
                $run->span->updateName(($isSingle ? null : $command->getName()) ?: 'console command');

                return;
            }
            $run->drop();
            $run->quietScope = Context::storage()->attach($run->quietContext());
        } catch (Throwable) {
            // tracing is best effort
        }
    }

    /**
     * What a listener does after the command and renders is not the render of a command that handled it.
     */
    private static function commandIsOver(Command $command): void
    {
        foreach (self::$runs as $run) {
            if ($run !== null && $run->runningCommand === $command) {
                $run->isCommandRunning = false;
            }
        }
    }

    private static function commandEnded(Command $command, ?int $exitCode, ?Throwable $exception): void
    {
        self::commandIsOver($command);
        foreach (self::$runs as $run) {
            if ($run === null || $run->isFinished || $run->bareCommand !== $command) {
                continue;
            }
            $run->bareCommand = null;

            try {
                $run->quietScope?->detach();
                $run->quietScope = null;
                if (!$run->isDropped) {
                    self::result($run, $exitCode, $exception);
                }
            } catch (Throwable) {
                // tracing is best effort
            }
        }
    }

    private static function result(ProvisionalSpan $run, ?int $exitCode, ?Throwable $exception): void
    {
        if ($exitCode !== null) {
            $run->span->setAttribute('process.exit.code', $exitCode);
        }
        if ($exception !== null) {
            $run->span->recordException($exception);
            $run->recorded = $exception;
        }
        if ($exception !== null || ($exitCode ?? 0) !== 0) {
            $run->span->setStatus(
                StatusCode::STATUS_ERROR,
                $exception?->getMessage() ?: sprintf('Exit code %d', $exitCode),
            );
        }
    }

    // null while the switch is unset, or cannot be read
    private static function switch(): ?bool
    {
        try {
            return Switches::get(ConsoleTracer::SWITCH_VARIABLE);
        } catch (Throwable) {
            return null;
        }
    }

    private static function start(): void
    {
        $run = null;
        try {
            $run = self::shouldStart() ? self::startSpan() : null;
        } catch (Throwable) {
            // tracing is best effort: no command may fail on it
        }
        self::$runs[] = $run;
    }

    private static function shouldStart(): bool
    {
        // the process of a RoadRunner worker, which sets RR_MODE, serves requests: no command is its trace
        return PHP_SAPI === 'cli'
            && getenv('RR_MODE') === false
            && self::switch() !== false
            && !Span::getCurrent()->getContext()->isValid();
    }

    private static function startSpan(): ?ProvisionalSpan
    {
        $span = Globals::tracerProvider()
            ->getTracer(ConsoleTracer::SCOPE)
            ->spanBuilder(self::PROVISIONAL_NAME)
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->startSpan();
        if (!$span->getContext()->isValid()) {
            return null;
        }

        // not activate(): the scope is detached out of order when a signal or exit() ends the process
        $outerContext = Context::getCurrent();

        $scope = Context::storage()->attach($span->storeInContext($outerContext));

        return new ProvisionalSpan($span, $scope, $outerContext);
    }

    private static function finish(?int $exitCode, ?Throwable $exception): void
    {
        $run = array_pop(self::$runs);
        if ($run === null || $run->isFinished) {
            return;
        }

        try {
            $run->quietScope?->detach();
            $run->quietScope = null;
            $run->scope->detach();
            if ($run->isClaimed) {
                // no code and no exception: exit() ends the run, maybe from handleSignal(), with no terminate event
                $signal = $exitCode === null && $exception === null ? ShutdownSpanCloser::pendingFailure() : null;
                if ($signal !== null) {
                    $run->span->setStatus(StatusCode::STATUS_ERROR, $signal);
                }
                if ($exitCode !== null) {
                    $run->span->setAttribute('process.exit.code', $exitCode);
                    if ($exitCode !== 0 && !self::isFailed($run->span)) {
                        $run->span->setStatus(StatusCode::STATUS_ERROR, sprintf('Exit code %d', $exitCode));
                    }
                }
                if ($exception !== null) {
                    if ($run->recorded !== $exception) {
                        $run->span->recordException($exception);
                    }
                    $run->span->setStatus(StatusCode::STATUS_ERROR, $exception->getMessage());
                }
            } elseif ($exception !== null || ($exitCode ?? 0) !== 0 || $run->hasError) {
                self::fail($run, $exitCode, $exception);
            } else {
                $run->drop();
            }
            // the traces of the runs that were dropped inside this one are newer in the registry than this one
            if ($run->isDropped) {
                $run->drop();
            }
        } catch (Throwable) {
            // tracing is best effort
        } finally {
            $run->isFinished = true;
            $run->span->end();
        }
    }

    private static function fail(ProvisionalSpan $run, ?int $exitCode, ?Throwable $exception): void
    {
        if ($exitCode !== null) {
            $run->span->setAttribute('process.exit.code', $exitCode);
        }
        // the error that the application rendered is already on the span
        if ($run->hasError) {
            return;
        }
        if ($exception !== null) {
            $run->span->recordException($exception);
        }
        $run->span->setStatus(
            StatusCode::STATUS_ERROR,
            $exception?->getMessage() ?: sprintf('Exit code %d', $exitCode ?? 1),
        );
    }

    private static function isFailed(SpanInterface $span): bool
    {
        return $span instanceof ReadableSpanInterface
            && $span->toSpanData()->getStatus()->getCode() === StatusCode::STATUS_ERROR;
    }

    /**
     * The code that Application::run() gives for an exception that it renders.
     */
    private static function exitCodeOf(Throwable $error): int
    {
        $code = $error->getCode();

        // the code that Symfony gives to exit()
        return is_numeric($code) && (int) $code > 0 ? min((int) $code, 255) : 1;
    }

    private static function rendered(Throwable $error): void
    {
        // the application that renders the error is the one of the run() that is under way
        $run = self::$runs === [] ? null : self::$runs[array_key_last(self::$runs)];
        // a command that prints an error that it handled is not a failed run, and the console tracer has recorded the
        // exception of a command already
        if ($run === null || $run->isFinished || $run->hasError || $run->recorded === $error
            || $run->isCommandRunning || $run->bareCommand !== null
        ) {
            return;
        }
        $run->hasError = true;
        $run->span->recordException($error);
        $run->span->setStatus(StatusCode::STATUS_ERROR, $error->getMessage());
        // the code that run() gives when it ends the process, which the post hook does not see
        $run->span->setAttribute('process.exit.code', self::exitCodeOf($error));
    }
}

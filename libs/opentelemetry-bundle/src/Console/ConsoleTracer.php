<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use Closure;
use Keboola\OpenTelemetryBundle\Sdk\ShutdownSpanCloser;
use Keboola\OpenTelemetryBundle\Sdk\Switches;
use OpenTelemetry\API\Trace\LocalRootSpan;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextInterface;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ReadableSpanInterface;
use ReflectionClass;
use ReflectionFunction;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Command\TraceableCommand;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\Console\Event\ConsoleCommandEvent;
use Symfony\Component\Console\Event\ConsoleErrorEvent;
use Symfony\Component\Console\Event\ConsoleSignalEvent;
use Symfony\Component\Console\Event\ConsoleTerminateEvent;
use Symfony\Component\Console\SignalRegistry\SignalRegistry;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Throwable;

use const SIGINT;
use const SIGQUIT;
use const SIGTERM;

/**
 * The root span of a console command, so that the work of the command is one trace (record 0017).
 *
 * @internal
 */
class ConsoleTracer implements EventSubscriberInterface
{
    public const SCOPE = 'keboola.opentelemetry_bundle.console';

    public const SWITCH_VARIABLE = 'KBC_OTEL_TRACE_CLI';

    /** Not released: https://github.com/open-telemetry/opentelemetry-php-contrib/pull/661 (record 0025) */
    private const CONTRIB_CONSOLE_SCOPE = 'io.opentelemetry.contrib.php.symfony_console';
    private const CONTRIB_SCOPE_PREFIX = 'io.opentelemetry.contrib.';

    /** @var list<TracedCommand> the commands that are running, the innermost last */
    private array $running = [];

    /**
     * @param list<string> $untracedCommands names or `*` patterns of the commands that get no root span while
     *     the switch is unset
     */
    public function __construct(
        private readonly TracerProviderInterface $tracerProvider,
        private readonly array $untracedCommands = [],
    ) {
    }

    public static function getSubscribedEvents(): array
    {
        return [
            // first in, last out: the span covers the other listeners
            ConsoleEvents::COMMAND => ['onCommand', 1024],
            ConsoleEvents::ERROR => ['onError', 1024],
            // before a listener can end the process
            ConsoleEvents::SIGNAL => ['onSignal', 1024],
            ConsoleEvents::TERMINATE => ['onTerminate', -1024],
        ];
    }

    public function onCommand(ConsoleCommandEvent $event): void
    {
        $command = $event->getCommand();
        if ($command !== null) {
            $this->running[] = $this->start($command);
            $this->watchSurvivedSignals();
        }
    }

    public function onError(ConsoleErrorEvent $event): void
    {
        $traced = $this->running[array_key_last($this->running) ?? 0] ?? null;
        if ($traced === null || $traced->command !== $event->getCommand()) {
            return;
        }

        $traced->error = $event->getError();
        if ($traced->isRoot) {
            $traced->span?->recordException($event->getError());
            if ($traced->run !== null) {
                $traced->run->recorded = $event->getError();
            }
        }
    }

    // no status on a span here: the listeners after this one and handleSignal() decide if the command goes on
    public function onSignal(ConsoleSignalEvent $event): void
    {
        // the other signals stop the command only when Symfony ends the process, which onTerminate() sees
        if (in_array($event->getHandlingSignal(), $this->stopSignals(), true)
            && $this->isRunning($event->getCommand())
            && !$this->isInUntraced()
        ) {
            ShutdownSpanCloser::failOpenSpans($this->signalDescription($event->getHandlingSignal()));
        }
    }

    public function onTerminate(ConsoleTerminateEvent $event): void
    {
        $command = $event->getCommand();
        if ($command === null || !$this->isRunning($command)) {
            return;
        }
        $signal = $event->getInterruptingSignal();
        if ($signal !== null) {
            $this->fail($signal);
            // Symfony calls exit() next, and the end of contrib then ends the span on the top of the stack before
            // the package ends the open spans at shutdown
            if (!$this->isInUntraced()) {
                Span::getCurrent()->setStatus(StatusCode::STATUS_ERROR, $this->signalDescription($signal));
            }
        }

        // a command inside this one whose end was not seen ends with it
        while (($traced = array_pop($this->running)) !== null && $traced->command !== $command) {
            $this->end($traced);
        }
        if ($traced === null) {
            return;
        }

        if ($traced->span !== null) {
            $exitCode = $event->getExitCode();
            $traced->span->setAttribute('process.exit.code', $exitCode);
            $isStoppedUntraced = $traced->isUntraced && $event->getInterruptingSignal() !== null;
            // the status of a signal says more than the exit code
            if (!$traced->isStopped && !$isStoppedUntraced && $exitCode !== 0) {
                $traced->span->setStatus(
                    StatusCode::STATUS_ERROR,
                    $traced->error?->getMessage() ?: sprintf('Exit code %d', $exitCode),
                );
            }
        }
        $this->end($traced);
    }

    // a handler behind the one of Symfony runs only when no listener and no handleSignal() has ended the process
    private function watchSurvivedSignals(): void
    {
        if (!function_exists('pcntl_signal_get_handler')) {
            return;
        }

        foreach ($this->stopSignals() as $signal) {
            // only where Symfony handles the signal: as its first handler this would keep it from ending the process
            $this->signalRegistryOf(pcntl_signal_get_handler($signal))
                ?->register($signal, static fn() => ShutdownSpanCloser::failOpenSpans(null));
        }
    }

    // the registry installs [$this, 'handle'], and in older versions of Symfony a closure of handle()
    private function signalRegistryOf(mixed $handler): ?SignalRegistry
    {
        $object = match (true) {
            $handler instanceof Closure => (new ReflectionFunction($handler))->getClosureThis(),
            is_array($handler) => $handler[0] ?? null,
            default => null,
        };

        return $object instanceof SignalRegistry ? $object : null;
    }

    /**
     * Not a class constant: without ext-pcntl the constants do not exist, and PHP resolves class constants when it
     * creates the object.
     *
     * @return list<int>
     */
    private function stopSignals(): array
    {
        return [SIGINT, SIGQUIT, SIGTERM];
    }

    private function isRunning(?Command $command): bool
    {
        return in_array($command, array_column($this->running, 'command'), true);
    }

    // every command that is running: the process can end before the outer ones do
    private function fail(int $signal): void
    {
        $description = $this->signalDescription($signal);
        foreach ($this->running as $traced) {
            // a signal is the normal way to stop a worker or a daemon, whose commands get no root
            if ($traced->isUntraced) {
                continue;
            }

            $traced->isStopped = true;
            $traced->span?->setStatus(StatusCode::STATUS_ERROR, $description);
            if (!$this->isInUntraced()) {
                // the spans that the signal cuts short, whoever started them: a status renames nothing (record 0006)
                ShutdownSpanCloser::failOpenSpans($description);
            }
        }
    }

    // a command without a root is running, whatever it runs itself
    private function isInUntraced(): bool
    {
        return in_array(true, array_column($this->running, 'isUntraced'), true);
    }

    private function signalDescription(int $signal): string
    {
        return 'terminated by signal ' . $signal;
    }

    private function start(Command $command): TracedCommand
    {
        // a command whose run has ended without its end event, because a listener failed first
        $this->running = array_values(array_filter(
            $this->running,
            static fn(TracedCommand $traced): bool => $traced->run === null || !$traced->run->isFinished,
        ));
        $name = $command->getName() ?: 'console command';
        // a command in a process of RoadRunner, which sets RR_MODE, serves the requests of a worker
        $isUntraced = getenv('RR_MODE') !== false || !$this->isTraced($command, $name);
        // the span of the run() that no command has taken over
        $provisional = ConsoleRunSpan::claim();
        if ($provisional !== null && $isUntraced) {
            $provisional->drop();
        } elseif ($provisional !== null) {
            $provisional->span->updateName($name);
            $provisional->isCommandRunning = true;
            $provisional->runningCommand = $command;

            return new TracedCommand($command, $provisional->span, true, null, false, $provisional);
        }
        $current = Span::getCurrent();

        if ($current->getContext()->isValid()) {
            // no second root: the outermost command gives its result to the root span of the process
            $processSpan = $this->running === [] && $provisional === null ? $this->ownLocalRootSpan() : null;
            // the units of a daemon must not join the span that contrib has over the whole command, nor the trace
            // that is dropped
            if ($isUntraced && $provisional !== null) {
                // the run detaches it at its end, when no listener got to the end of the command
                $provisional->quietScope = $this->activate($provisional->quietContext());
                $scope = null;
            } elseif ($isUntraced && $this->isOfScope($current, self::CONTRIB_CONSOLE_SCOPE)) {
                $scope = $this->activate(Span::getInvalid()->storeInContext(Context::getCurrent()));
            } else {
                $scope = null;
            }

            return new TracedCommand($command, $processSpan, false, $scope, $isUntraced, $provisional);
        }

        if ($isUntraced) {
            return new TracedCommand($command, isUntraced: true);
        }

        $span = $this->tracerProvider->getTracer(self::SCOPE)
            ->spanBuilder($name)
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->startSpan();

        return new TracedCommand($command, $span, true, $this->activate($span->storeInContext(Context::getCurrent())));
    }

    // the switch wins over the list and the attribute: on traces every command, off none
    private function isTraced(Command $command, string $name): bool
    {
        try {
            $switch = Switches::get(self::SWITCH_VARIABLE);
        } catch (Throwable) {
            // tracing is best effort: no command may fail on it, and the list and the attribute still decide
            $switch = null;
        }

        return $switch ?? !($this->isListedAsUntraced($name) || $this->isMarkedAsUntraced($command));
    }

    private function isMarkedAsUntraced(Command $command): bool
    {
        // FrameworkBundle wraps the commands that it profiles
        if ($command instanceof TraceableCommand) {
            $command = $command->command;
        }

        /** @var list<class-string|null> $classes */
        $classes = [$command::class];
        // Symfony 7.4 and newer (Command::getCode()): an invokable command, or a command of a method, is a Command that
        // runs the closure of the invokable or of the method
        $code = method_exists($command, 'getCode') ? $command->getCode() : null;
        if (is_callable($code)) {
            try {
                $function = new ReflectionFunction($code instanceof Closure ? $code : Closure::fromCallable($code));
            } catch (Throwable) {
                // a code that cannot be reflected is not marked
                $function = null;
            }
            // a mark counts where it is written: a closure that is not a method (`fn () => $this->work()`) has none
            if ($function !== null && !str_starts_with($function->getShortName(), '{closure')) {
                if ($function->getAttributes(UntracedCommand::class) !== []) {
                    return true;
                }
                // a static method has no object, only the class that it belongs to
                $object = $function->getClosureThis();
                $classes[] = $object !== null ? $object::class : $function->getClosureScopeClass()?->getName();
            }
        }

        foreach ($classes as $class) {
            if ($class !== null && $this->isMarkedClass($class)) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param class-string $class
     */
    private function isMarkedClass(string $class): bool
    {
        $reflection = new ReflectionClass($class);
        while ($reflection !== false) {
            if ($reflection->getAttributes(UntracedCommand::class) !== []) {
                return true;
            }
            $reflection = $reflection->getParentClass();
        }

        return false;
    }

    private function isListedAsUntraced(string $name): bool
    {
        foreach ($this->untracedCommands as $pattern) {
            if (fnmatch($pattern, $name)) {
                return true;
            }
        }

        return false;
    }

    // not Context::activate(): while assertions are on, its scopes report any other order of detaching as an error,
    // which a signal or exit() during the command causes, and in debug mode Symfony throws that error
    private function activate(ContextInterface $context): ScopeInterface
    {
        return Context::storage()->attach($context);
    }

    // the scope first: ending the span must not leave it current
    private function end(TracedCommand $traced): void
    {
        try {
            $traced->scope?->detach();
            if ($traced->run !== null && !$traced->isRoot) {
                $traced->run->quietScope?->detach();
                $traced->run->quietScope = null;
            }
        } finally {
            // the span of run() ends with it
            if ($traced->isRoot && $traced->run === null) {
                $traced->span?->end();
            }
        }
    }

    // null for a span of contrib, which the package leaves as it is (record 0006)
    private function ownLocalRootSpan(): ?SpanInterface
    {
        $span = LocalRootSpan::current();

        return $span->isRecording() && !$this->isOfScope($span, self::CONTRIB_SCOPE_PREFIX) ? $span : null;
    }

    private function isOfScope(SpanInterface $span, string $scopePrefix): bool
    {
        return $span instanceof ReadableSpanInterface
            && str_starts_with($span->getInstrumentationScope()->getName(), $scopePrefix);
    }
}

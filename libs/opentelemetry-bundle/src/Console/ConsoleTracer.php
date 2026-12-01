<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use Keboola\OpenTelemetryBundle\Sdk\ShutdownSpanCloser;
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
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\Console\Event\ConsoleCommandEvent;
use Symfony\Component\Console\Event\ConsoleErrorEvent;
use Symfony\Component\Console\Event\ConsoleSignalEvent;
use Symfony\Component\Console\Event\ConsoleTerminateEvent;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;

use const SIGINT;
use const SIGQUIT;
use const SIGTERM;

/**
 * The root span of a console command, so that the work of the command is one trace (record 0017).
 */
class ConsoleTracer implements EventSubscriberInterface
{
    private const SCOPE = 'keboola.opentelemetry_bundle.console';

    private const LONG_RUNNING_COMMANDS = ['messenger:consume'];
    private const COMMANDS_WITHOUT_ROOT = ['cache:*', 'assets:*'];

    /** Not released: https://github.com/open-telemetry/opentelemetry-php-contrib/pull/661 (record 0025) */
    private const CONTRIB_CONSOLE_SCOPE = 'io.opentelemetry.contrib.php.symfony_console';
    private const CONTRIB_SCOPE_PREFIX = 'io.opentelemetry.contrib.';

    /** @var list<string> */
    private readonly array $longRunningCommands;
    /** @var list<TracedCommand> the commands that are running, the innermost last */
    private array $running = [];

    /**
     * @param array<string> $longRunningCommands names of commands, or patterns such as `app:worker:*`
     */
    public function __construct(
        private readonly TracerProviderInterface $tracerProvider,
        array $longRunningCommands = [],
    ) {
        $this->longRunningCommands = [...self::LONG_RUNNING_COMMANDS, ...array_values($longRunningCommands)];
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
        }
    }

    public function onSignal(ConsoleSignalEvent $event): void
    {
        // the other signals stop the command only when Symfony ends the process, which onTerminate() sees
        if (in_array($event->getHandlingSignal(), [SIGINT, SIGQUIT, SIGTERM], true)
            && $this->isRunning($event->getCommand())
        ) {
            $this->fail($event->getHandlingSignal());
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
            if (!$this->isInDaemon()) {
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
            $isStoppedDaemon = $traced->isLongRunning && $event->getInterruptingSignal() !== null;
            // the status of a signal says more than the exit code
            if (!$traced->isStopped && !$isStoppedDaemon && $exitCode !== 0) {
                $traced->span->setStatus(
                    StatusCode::STATUS_ERROR,
                    $traced->error?->getMessage() ?: sprintf('Exit code %d', $exitCode),
                );
            }
        }
        $this->end($traced);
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
            // a signal is the normal way to stop a daemon
            if ($traced->isLongRunning) {
                continue;
            }

            $traced->isStopped = true;
            $traced->span?->setStatus(StatusCode::STATUS_ERROR, $description);
            if (!$this->isInDaemon()) {
                // the spans that the signal cuts short, whoever started them: a status renames nothing (record 0006)
                ShutdownSpanCloser::failOpenSpans($description);
            }
        }
    }

    // a daemon is running, whatever it runs itself
    private function isInDaemon(): bool
    {
        return in_array(true, array_column($this->running, 'isLongRunning'), true);
    }

    private function signalDescription(int $signal): string
    {
        return 'terminated by signal ' . $signal;
    }

    private function start(Command $command): TracedCommand
    {
        $name = $command->getName() ?: 'console command';
        // a command in a process of RoadRunner, which sets RR_MODE, serves the requests of a worker
        $isLongRunning = getenv('RR_MODE') !== false || $this->matches($name, $this->longRunningCommands);
        $current = Span::getCurrent();

        if ($current->getContext()->isValid()) {
            // no second root: the outermost command gives its result to the root span of the process
            $processSpan = $this->running === [] ? $this->ownLocalRootSpan() : null;
            // the units of a daemon must not join the span that contrib has over the whole command
            $scope = $isLongRunning && $this->isOfScope($current, self::CONTRIB_CONSOLE_SCOPE)
                ? $this->activate(Context::getRoot())
                : null;

            return new TracedCommand($command, $processSpan, false, $scope, $isLongRunning);
        }

        if ($isLongRunning || $this->matches($name, self::COMMANDS_WITHOUT_ROOT)) {
            return new TracedCommand($command, isLongRunning: $isLongRunning);
        }

        $span = $this->tracerProvider->getTracer(self::SCOPE)
            ->spanBuilder($name)
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->startSpan();

        return new TracedCommand($command, $span, true, $this->activate($span->storeInContext(Context::getCurrent())));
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
        } finally {
            if ($traced->isRoot) {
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

    /**
     * @param list<string> $patterns
     */
    private function matches(string $name, array $patterns): bool
    {
        foreach ($patterns as $pattern) {
            if (fnmatch($pattern, $name, FNM_NOESCAPE)) {
                return true;
            }
        }

        return false;
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use Keboola\OpenTelemetryBundle\Console\UntracedCommands;
use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use Throwable;

/**
 * Ends the spans that are still in scope when the process ends, so they are exported: after `exit` or a fatal
 * error nothing else ends them (record 0016).
 *
 * @internal
 */
class ShutdownSpanCloser
{
    private const FATAL_ERRORS = [
        E_ERROR => 'E_ERROR',
        E_PARSE => 'E_PARSE',
        E_CORE_ERROR => 'E_CORE_ERROR',
        E_COMPILE_ERROR => 'E_COMPILE_ERROR',
        E_USER_ERROR => 'E_USER_ERROR',
        E_RECOVERABLE_ERROR => 'E_RECOVERABLE_ERROR',
    ];

    private static ?string $failure = null;
    private static bool $shuttingDown = false;

    /**
     * Makes the spans that are still open at shutdown fail with this description, such as after a signal.
     */
    public static function failOpenSpans(string $description): void
    {
        self::$failure = $description;
    }

    /**
     * The description given to failOpenSpans(), if any.
     */
    public static function pendingFailure(): ?string
    {
        return self::$failure;
    }

    /**
     * "PHP fatal error <type>" when the last error of the process was a fatal one, null otherwise.
     */
    public static function fatalError(): ?string
    {
        // only the type: the message of the error can hold anything
        $type = self::FATAL_ERRORS[error_get_last()['type'] ?? 0] ?? null;

        return $type !== null ? 'PHP fatal error ' . $type : null;
    }

    /**
     * Must be called before the SDK builds its providers: shutdown functions run in the order of their
     * registration, and the SDK queues its export from its own.
     */
    public static function register(): void
    {
        register_shutdown_function(static function (): void {
            self::$shuttingDown = true;
            // the work of the shutdown functions that follow is outside the command, which `exit()` left open
            UntracedCommands::closeAll(Clock::getDefault()->now());
            // read now, because a shutdown function of the application can replace the last error
            $fatalError = self::fatalError();
            // queued again, to run after the shutdown functions that the application has registered, and still
            // before the SDK exports
            register_shutdown_function(self::closeSpans(...), $fatalError);
        });
    }

    /**
     * Whether the shutdown functions of the process run. Always false with a disabled SDK.
     */
    public static function isShuttingDown(): bool
    {
        return self::$shuttingDown;
    }

    private static function closeSpans(?string $fatalError): void
    {
        try {
            $failure = $fatalError ?? self::$failure;

            while (($scope = Context::storage()->scope()) !== null) {
                $span = Span::fromContext($scope->context());
                $scope->detach();
                if (!$span->isRecording()) {
                    continue;
                }
                if ($failure !== null) {
                    $span->setStatus(StatusCode::STATUS_ERROR, $failure);
                }
                $span->end();
            }
        } catch (Throwable) {
            // tracing is best effort
        }
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use Throwable;

/**
 * Ends the spans that are still in scope when the process ends, so they are exported: after `exit` or a fatal
 * error nothing else ends them (record 0016).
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

    /**
     * Must be called before the SDK builds its providers: shutdown functions run in the order of their
     * registration, and the SDK exports in its own.
     */
    public static function register(): void
    {
        register_shutdown_function(self::closeSpans(...));
    }

    private static function closeSpans(): void
    {
        try {
            // only the type: the message of the error can hold anything
            $fatalError = self::FATAL_ERRORS[error_get_last()['type'] ?? 0] ?? null;

            while (($scope = Context::storage()->scope()) !== null) {
                $span = Span::fromContext($scope->context());
                $scope->detach();
                if (!$span->isRecording()) {
                    continue;
                }
                if ($fatalError !== null) {
                    $span->setStatus(StatusCode::STATUS_ERROR, 'PHP fatal error ' . $fatalError);
                }
                $span->end();
            }
        } catch (Throwable) {
            // tracing is best effort
        }
    }
}

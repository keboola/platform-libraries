<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Process;

use Keboola\OpenTelemetryBundle\Sdk\ShutdownSpanCloser;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;

/**
 * Lets a command line script that has no signal handling of its own end properly on SIGTERM and SIGINT, so its
 * spans are exported (record 0030). Not for Symfony Console commands and Messenger consumers, which handle
 * signals themselves.
 */
class SignalExit
{
    use LogsMessagesTrait;

    /** The shell convention for the exit code of a process that a signal ended. */
    private const EXIT_CODE_BASE = 128;

    private static bool $exiting = false;

    /**
     * On SIGTERM or SIGINT the script then ends as with `exit(128 + <signal>)`, and the open spans have the
     * status ERROR. Replaces the handlers that the script has for these two signals.
     *
     * @return bool false when nothing was installed: outside the command line, or without ext-pcntl
     */
    public static function install(): bool
    {
        if (PHP_SAPI !== 'cli' && PHP_SAPI !== 'phpdbg') {
            return false;
        }
        if (!function_exists('pcntl_signal') || !function_exists('pcntl_async_signals')) {
            self::logWarning(
                'ext-pcntl is not available: a signal ends the process without ending its spans or exporting them',
            );

            return false;
        }

        pcntl_async_signals(true);

        return pcntl_signal(SIGTERM, self::exit(...)) && pcntl_signal(SIGINT, self::exit(...));
    }

    private static function exit(int $signal): void
    {
        // exit() in a shutdown function skips the ones that are left, the export among them
        if (self::$exiting || ShutdownSpanCloser::isShuttingDown()) {
            return;
        }
        self::$exiting = true;
        ShutdownSpanCloser::failOpenSpans('terminated by signal ' . $signal);

        exit(self::EXIT_CODE_BASE + $signal);
    }
}

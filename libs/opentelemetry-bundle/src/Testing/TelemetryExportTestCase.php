<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Testing;

use Composer\InstalledVersions;
use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Opentelemetry\Proto\Trace\V1\Span;
use Opentelemetry\Proto\Trace\V1\Span\SpanKind;
use PHPUnit\Framework\TestCase;
use RuntimeException;

/**
 * Proves that a service is set up to export its spans: it runs a request or a command of the service in a new PHP
 * process that exports to a receiver of this test.
 *
 * Needs PHPUnit. See README.md and record 0046.
 */
abstract class TelemetryExportTestCase extends TestCase
{
    private const SHOWN_OUTPUT = 4000;

    /**
     * Sends `GET $path` through the kernel in the `test` environment, and fails unless the SERVER span of the
     * request is exported and continues the trace of the caller.
     *
     * @param string $kernelClass the kernel of the service
     * @param string $path one that answers without an error and without credentials, such as the health check
     * @param array<string, string> $environment what the process needs on top of the environment of the tests
     * @param bool $checkLogs whether a line that is logged during the request must be in the standard or error
     *     output with the trace id
     */
    final protected function assertRequestIsExported(
        string $kernelClass,
        string $path,
        array $environment = [],
        bool $checkLogs = true,
    ): void {
        self::requireExtension();
        $traceId = bin2hex(random_bytes(16));
        $parentId = bin2hex(random_bytes(8));
        $logMessage = $checkLogs ? 'telemetry export check ' . bin2hex(random_bytes(8)) : '';
        $resultFile = tempnam(sys_get_temp_dir(), 'export-check-');
        if ($resultFile === false) {
            throw new RuntimeException('Cannot create a temporary file');
        }

        $php = new PhpWithReceiver();
        try {
            $run = $this->runInProject(
                $php,
                [
                    __DIR__ . '/export-request.php',
                    $kernelClass,
                    $path,
                    '00-' . $traceId . '-' . $parentId . '-01',
                    $resultFile,
                    $logMessage,
                ],
                $environment,
            );
            /** @var array{hasBundle: bool, status: int, body: string, canLog: bool}|null $result */
            $result = json_decode((string) file_get_contents($resultFile), true);
        } finally {
            unlink($resultFile);
        }

        if ($run->exitCode !== 0 || $result === null) {
            self::fail(sprintf(
                "The request did not finish: the process ended with exit code %d.\n%s",
                $run->exitCode,
                self::outputOf($run),
            ));
        }
        if (!$result['hasBundle']) {
            self::failWithoutBundle();
        }
        if ($result['status'] >= 400) {
            self::fail(sprintf(
                'GET %s answered %d. Give a path that answers without an error and without credentials, such as the '
                . "health check.\n%s\n%s",
                $path,
                $result['status'],
                $result['body'],
                self::outputOf($run),
            ));
        }

        $spans = $php->exportedSpans();
        if ($spans === []) {
            self::failWithoutSpans($run, 'OTEL_PHP_DISABLED_INSTRUMENTATIONS must not turn off "symfony".');
        }
        $serverSpans = array_filter(
            $spans,
            static fn(Span $span): bool => $span->getKind() === SpanKind::SPAN_KIND_SERVER,
        );
        if ($serverSpans === []) {
            self::fail('No SERVER span was exported for the request, only: ' . self::names($spans));
        }
        $isContinued = array_filter(
            $serverSpans,
            static fn(Span $span): bool => bin2hex($span->getTraceId()) === $traceId
                && bin2hex($span->getParentSpanId()) === $parentId,
        ) !== [];
        if (!$isContinued) {
            self::fail(
                'The SERVER span of the request does not continue the incoming traceparent. Check that '
                . 'OTEL_PROPAGATORS is not set, also not in .env.',
            );
        }
        if ($checkLogs) {
            self::requireLogWithTraceId($run, $result['canLog'], $logMessage, $traceId);
        }

        $this->addToAssertionCount(1);
    }

    /**
     * Runs `bin/console $command` in the `test` environment, and fails unless the span of the command is exported.
     *
     * @param string $command the name of a command that changes nothing
     * @param array<string, string> $environment what the process needs on top of the environment of the tests
     */
    final protected function assertCommandIsExported(string $command = 'about', array $environment = []): void
    {
        self::requireExtension();
        $php = new PhpWithReceiver();
        $run = $this->runInProject($php, ['bin/console', $command, '--no-ansi'], $environment);

        if ($run->exitCode !== 0) {
            self::fail(sprintf(
                "bin/console %s ended with exit code %d.\n%s",
                $command,
                $run->exitCode,
                self::outputOf($run),
            ));
        }
        // also when the span arrives: KBC_OTEL_TRACE_CLI=on in php.ini traces a command without the bundle
        $this->requireBundleInConfiguration();
        $spans = $php->exportedSpans();
        $isExported = array_filter(
            $spans,
            static fn(Span $span): bool => $span->getKind() === SpanKind::SPAN_KIND_SERVER
                && $span->getName() === $command,
        ) !== [];
        if (!$isExported) {
            $hint = 'The command must not be in console.untraced_commands, nor have #[UntracedCommand], and '
                . 'KBC_OTEL_TRACE_CLI must not be off in php.ini or .env.';
            if ($spans === []) {
                self::failWithoutSpans($run, $hint);
            }
            self::fail(sprintf(
                'No span of the command "%s" was exported, only: %s. %s',
                $command,
                self::names($spans),
                $hint,
            ));
        }

        $this->addToAssertionCount(1);
    }

    /**
     * The directory with `vendor/`, `bin/console` and `.env`: that of the root package of Composer.
     */
    protected function projectDirectory(): string
    {
        return InstalledVersions::getRootPackage()['install_path'];
    }

    /**
     * @param list<string> $arguments
     * @param array<string, string> $environment
     */
    private function runInProject(PhpWithReceiver $php, array $arguments, array $environment): PhpRun
    {
        return $php->run($arguments, $environment + [
            'APP_ENV' => 'test',
            // Dotenv overwrites what it has loaded before: what the process gets from the tests must win over .env
            'SYMFONY_DOTENV_VARS' => '',
            'SHELL_VERBOSITY' => '0',
            // a switch in the environment of the tests would decide in place of the application
            'KBC_OTEL_TRACE_CLI' => '',
        ], $this->projectDirectory());
    }

    private function requireBundleInConfiguration(): void
    {
        $file = $this->projectDirectory() . '/config/bundles.php';
        if (!is_file($file)) {
            return;
        }
        /** @var array<string, array<string, bool>> $bundles */
        $bundles = require $file;
        $environments = $bundles[KeboolaOpenTelemetryBundle::class] ?? [];
        if (!($environments['test'] ?? $environments['all'] ?? false)) {
            self::failWithoutBundle();
        }
    }

    private static function requireExtension(): void
    {
        if (!extension_loaded('opentelemetry')) {
            self::fail(sprintf(
                'The PHP extension opentelemetry is not loaded in %s, so no span is made. Install it in the image.',
                PHP_BINARY,
            ));
        }
    }

    private static function requireLogWithTraceId(PhpRun $run, bool $canLog, string $message, string $traceId): void
    {
        $turnOff = 'or pass checkLogs: false.';
        if (!$canLog) {
            self::fail(
                'The test cannot write a log line: there is no test.service_container. Set framework.test in the test '
                . 'environment, ' . $turnOff,
            );
        }
        $lines = array_filter(
            explode("\n", $run->output . "\n" . $run->errorOutput),
            static fn(string $line): bool => str_contains($line, $message),
        );
        if ($lines === []) {
            self::fail(
                'The line that the test logged during the request is not in the output of the process. Log to '
                . 'php://stderr or php://stdout in the test environment, ' . $turnOff,
            );
        }
        if (array_filter($lines, static fn(string $line): bool => str_contains($line, $traceId)) === []) {
            self::fail(
                'The line that the test logged during the request has no trace id. Check that MonologBundle is '
                . "registered, logs.processor is on and the formatter writes `extra`.\n" . implode("\n", $lines),
            );
        }
    }

    private static function failWithoutBundle(): never
    {
        self::fail(
            'KeboolaOpenTelemetryBundle is not registered in the test environment. Add it to config/bundles.php: '
            . "Keboola\\OpenTelemetryBundle\\KeboolaOpenTelemetryBundle::class => ['all' => true],",
        );
    }

    private static function failWithoutSpans(PhpRun $run, string $hint): never
    {
        $errors = array_filter(
            explode("\n", $run->errorOutput),
            static fn(string $line): bool => str_contains($line, PhpWithReceiver::SDK_ERROR),
        );

        self::fail(sprintf(
            'No span was exported. Check that the code does not turn the export off, such as with an OTEL_* setting '
            . "in php.ini or in the entry script. %s\n%s",
            $hint,
            $errors === [] ? self::outputOf($run) : implode("\n", $errors),
        ));
    }

    /**
     * @param array<Span> $spans
     */
    private static function names(array $spans): string
    {
        return implode(', ', array_map(static fn(Span $span): string => '"' . $span->getName() . '"', $spans));
    }

    private static function outputOf(PhpRun $run): string
    {
        return sprintf(
            "Standard output:\n%s\nError output:\n%s",
            substr($run->output, -self::SHOWN_OUTPUT),
            substr($run->errorOutput, -self::SHOWN_OUTPUT),
        );
    }
}

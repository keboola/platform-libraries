<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Testing;

use Composer\InstalledVersions;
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
     * request is exported with its status code and continues the trace of the caller.
     *
     * @param string $kernelClass the kernel of the service
     * @param string $path one that answers without an error and without credentials, such as the health check
     * @param array<string, string> $environment what the process needs on top of the environment of the tests
     * @param bool $checkLogs whether a line that is logged during the request must be in the standard or error
     *     output with the trace id
     * @param string|null $bootstrap a PHP file to load before the kernel is created, absolute or relative to the
     *     project directory
     */
    final protected function assertRequestIsExported(
        string $kernelClass,
        string $path,
        array $environment = [],
        bool $checkLogs = true,
        ?string $bootstrap = null,
    ): void {
        self::requireExtension();
        $bootstrapFile = $bootstrap === null ? '' : $this->bootstrapFile($bootstrap);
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
                    $bootstrapFile,
                ],
                $environment,
            );
            /** @var array{hasBundle: bool, environment: string, canLog: bool, status: int, body: string}|null $result */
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
        // a process that ends exports an open span, a worker that goes on does not
        if (!self::hasStatusCode($serverSpans)) {
            self::fail(
                'The SERVER span has no http.response.status_code, so the request did not end in '
                . 'HttpKernel::terminate(). A RoadRunner worker exports no such span. Check terminate() of the kernel.',
            );
        }
        if ($checkLogs) {
            if (!$result['canLog']) {
                self::fail(sprintf(
                    'The test cannot reach the logger of the application in the environment "%s". It can only in the '
                    . 'environment "test"; there, clear a cache that is older than the bundle. Or pass '
                    . 'checkLogs: false.',
                    $result['environment'],
                ));
            }
            self::requireLogWithTraceId($run, $logMessage, $traceId);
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
        $spans = $php->exportedSpans();
        $this->requireBundleInConsole($php, $environment);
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

    private function bootstrapFile(string $bootstrap): string
    {
        $file = str_starts_with($bootstrap, '/') ? $bootstrap : $this->projectDirectory() . '/' . $bootstrap;
        if (!is_file($file)) {
            self::fail(sprintf('The bootstrap file %s does not exist.', $bootstrap));
        }

        return $file;
    }

    /**
     * A span of the command does not prove it: with KBC_OTEL_TRACE_CLI on, Composer alone makes the same one.
     *
     * @param array<string, string> $environment
     */
    private function requireBundleInConsole(PhpWithReceiver $php, array $environment): void
    {
        $run = $this->runInProject(
            $php,
            ['bin/console', 'debug:container', '--parameters', '--format=json', '--no-ansi'],
            $environment,
        );
        // searched as text: an application can print lines of its own around the JSON
        if ($run->exitCode !== 0 || !str_contains($run->output, '"kernel.environment"')) {
            self::fail(sprintf(
                'Cannot check that KeboolaOpenTelemetryBundle is registered: bin/console debug:container '
                . "--parameters --format=json ended with exit code %d and no list of parameters.\n%s",
                $run->exitCode,
                self::outputOf($run),
            ));
        }
        if (!str_contains($run->output, '"keboola_open_telemetry.app_name"')) {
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

    private static function requireLogWithTraceId(PhpRun $run, string $message, string $traceId): void
    {
        $lines = array_filter(
            explode("\n", $run->output . "\n" . $run->errorOutput),
            static fn(string $line): bool => str_contains($line, $message),
        );
        if ($lines === []) {
            self::fail(
                'The line that the test logged during the request is not in the output of the process. In the test '
                . 'environment, log level error of the channel app to php://stderr or php://stdout, or pass '
                . 'checkLogs: false.',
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
            'No span was exported. Check that OTEL_SDK_DISABLED, OTEL_TRACES_EXPORTER and OTEL_TRACES_SAMPLER are not '
            . "set in php.ini or .env. %s\n%s",
            $hint,
            $errors === [] ? self::outputOf($run) : implode("\n", $errors),
        ));
    }

    /**
     * @param array<Span> $spans
     */
    private static function hasStatusCode(array $spans): bool
    {
        foreach ($spans as $span) {
            foreach ($span->getAttributes() as $attribute) {
                if ($attribute->getKey() === 'http.response.status_code') {
                    return true;
                }
            }
        }

        return false;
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

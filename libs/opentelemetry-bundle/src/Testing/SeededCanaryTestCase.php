<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Testing;

use InvalidArgumentException;
use Keboola\OpenTelemetryBundle\Export\RedactingSpanExporter;
use LogicException;
use Opentelemetry\Proto\Collector\Trace\V1\ExportTraceServiceRequest;
use PHPUnit\Framework\Attributes\After;
use PHPUnit\Framework\TestCase;
use RuntimeException;

/**
 * Proves that secrets do not leave a service in its telemetry: plant canaries, run code in a new PHP process
 * that exports to a receiver of this test, and assert that no canary arrived there.
 *
 * Needs PHPUnit. See README.md and record 0032.
 */
abstract class SeededCanaryTestCase extends TestCase
{
    private const MINIMUM_SECRET_LENGTH = 8;
    /** How the OpenTelemetry SDK starts the line of an error in its log. */
    private const SDK_ERROR = 'OpenTelemetry: [error]';

    private ?OtlpReceiver $receiver = null;
    /** @var array<string, string> the secrets by their labels */
    private array $canaries = [];
    /** @var list<string> */
    private array $logs = [];

    /**
     * A new secret that must not leave the process. It holds lower case letters and digits only, so it can be
     * put into a URL, an SQL statement, a header or a JSON text as it is.
     */
    final protected function canary(string $label): string
    {
        return $this->watchSecret($label, 'cnry' . bin2hex(random_bytes(12)));
    }

    /**
     * Watches for a secret of your own, such as the password in the configuration of your tests. It is found as
     * it is, URL encoded and JSON escaped, in any case of its letters.
     */
    final protected function watchSecret(string $label, string $secret): string
    {
        if (strlen($secret) < self::MINIMUM_SECRET_LENGTH) {
            throw new InvalidArgumentException(sprintf(
                'The secret "%s" is shorter than %d bytes, so it could be found by chance',
                $label,
                self::MINIMUM_SECRET_LENGTH,
            ));
        }
        if (isset($this->canaries[$label])) {
            throw new LogicException(sprintf('There is a canary "%s" already', $label));
        }

        return $this->canaries[$label] = $secret;
    }

    /**
     * The environment that makes a process export all its telemetry to the receiver of this test. Use it when
     * you start a process, such as a server, yourself.
     *
     * @return array<string, string>
     */
    final protected function telemetryEnvironment(): array
    {
        $url = $this->receiver()->url();

        $environment = [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_SDK_DISABLED' => 'false',
            'OTEL_TRACES_EXPORTER' => 'otlp',
            'OTEL_TRACES_SAMPLER' => 'always_on',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $url,
            'OTEL_PHP_LOG_DESTINATION' => 'stderr',
            // a test that passes with redaction off proves nothing
            'KBC_OTEL_REDACTION' => 'on',
            // Composer sets it for its scripts, such as `composer tests`, and the SDK does not start with it
            'COMPOSER_DEV_MODE' => '0',
        ];
        // the settings of one signal win over the general ones
        foreach (['TRACES' => 'v1/traces', 'METRICS' => 'v1/metrics', 'LOGS' => 'v1/logs'] as $signal => $path) {
            $environment['OTEL_EXPORTER_OTLP_' . $signal . '_ENDPOINT'] = $url . '/' . $path;
            $environment['OTEL_EXPORTER_OTLP_' . $signal . '_PROTOCOL'] = 'http/protobuf';
            // a slow machine must not lose an export, which would let a leak pass
            $environment['OTEL_EXPORTER_OTLP_' . $signal . '_TIMEOUT'] = '10000';
        }

        return $environment;
    }

    /**
     * Runs PHP in a new process and waits for its end. The process gets the environment of this one without its
     * `OTEL_*` variables, then telemetryEnvironment(), then $environment. `KBC_OTEL_REDACTION` is always `on`, so
     * that a test cannot pass with redaction off. Its output counts as logs.
     *
     * @param list<string> $arguments of the `php` command, such as `['bin/console', 'app:import']`
     * @param array<string, string> $environment
     */
    final protected function runPhp(array $arguments, array $environment = []): PhpRun
    {
        $errorFile = tmpfile();
        if ($errorFile === false) {
            throw new RuntimeException('Cannot create a temporary file');
        }
        $process = proc_open(
            [PHP_BINARY, ...$arguments],
            [1 => ['pipe', 'w'], 2 => $errorFile],
            $pipes,
            null,
            ['KBC_OTEL_REDACTION' => 'on'] + $environment + $this->telemetryEnvironment()
                + self::environmentWithoutOtelSettings(),
        );
        if ($process === false) {
            throw new RuntimeException('Cannot start PHP');
        }
        /** @var array{1: resource} $pipes */
        $output = (string) stream_get_contents($pipes[1]);
        fclose($pipes[1]);
        $exitCode = proc_close($process);
        rewind($errorFile);
        $run = new PhpRun($exitCode, $output, (string) stream_get_contents($errorFile));
        $this->collectLog($run->output);
        $this->collectLog($run->errorOutput);

        return $run;
    }

    /**
     * Adds what the code has logged elsewhere, such as the content of a log file.
     */
    final protected function collectLog(string $log): void
    {
        if ($log !== '') {
            $this->logs[] = $log;
        }
    }

    /**
     * What arrived for the traces so far, to check that the code recorded what the test expects.
     *
     * @return list<ExportTraceServiceRequest>
     */
    final protected function exportedTraces(): array
    {
        $traces = [];
        foreach ($this->receiver()->requests() as $request) {
            if ($request['path'] !== '/v1/traces') {
                continue;
            }
            $export = new ExportTraceServiceRequest();
            $export->mergeFromString($request['body']);
            $traces[] = $export;
        }

        return $traces;
    }

    /**
     * @return list<string> the names of the exported spans, in the order of their export
     */
    final protected function exportedSpanNames(): array
    {
        $names = [];
        foreach ($this->exportedTraces() as $export) {
            foreach ($export->getResourceSpans() as $resourceSpans) {
                foreach ($resourceSpans->getScopeSpans() as $scopeSpans) {
                    foreach ($scopeSpans->getSpans() as $span) {
                        $names[] = $span->getName();
                    }
                }
            }
        }

        return $names;
    }

    /**
     * Fails when a canary is in anything that was exported: spans with their resources and scopes, metrics and
     * log records. It also fails when no span arrived, and when a collected log has an error of OpenTelemetry,
     * such as a failed export, or the warning that redaction is off, as such a test proves nothing.
     *
     * Call it after the processes have ended, or have exported what they hold.
     *
     * @param array<string, string> $knownLeaks reasons by the labels of canaries that are exported. Each of them
     *     must still be found, so the list stays true.
     */
    final protected function assertNoCanaryExported(array $knownLeaks = []): void
    {
        self::assertNotEmpty($this->canaries, 'No canary was planted');
        self::assertNotEmpty(
            $this->exportedSpanNames(),
            'No span was exported, so this test proves nothing. Is the process still running, or did its export '
            . 'fail? Its logs say.',
        );

        foreach ($this->logs as $log) {
            // an assertion on the text would print the log, which can hold a canary
            self::assertFalse(
                str_contains($log, self::SDK_ERROR),
                sprintf(
                    'A process logged an error, so telemetry may be missing and this test proves nothing: look for '
                    . '"%s" in its logs',
                    self::SDK_ERROR,
                ),
            );
            self::assertFalse(
                str_contains($log, RedactingSpanExporter::OFF_WARNING),
                'A process ran with redaction off, so this test proves nothing about redaction',
            );
        }

        $texts = [];
        foreach ($this->receiver()->requests() as $request) {
            $texts[] = ['was exported to ' . $request['path'], $request['body']];
        }
        $this->assertCanariesOnlyWhereKnown($texts, $knownLeaks, 'was not exported');
    }

    /**
     * Fails when a canary is in the output of a process of runPhp() or in a log of collectLog(). The package
     * does not redact logs: what your code logs is yours to keep free of secrets.
     *
     * @param array<string, string> $knownLeaks as in assertNoCanaryExported()
     */
    final protected function assertNoCanaryInLogs(array $knownLeaks = []): void
    {
        self::assertNotEmpty($this->canaries, 'No canary was planted');
        self::assertNotEmpty($this->logs, 'No log was collected, so this test proves nothing');

        $this->assertCanariesOnlyWhereKnown(
            array_map(static fn(string $log): array => ['is in the logs', $log], $this->logs),
            $knownLeaks,
            'is not in the logs',
        );
    }

    #[After]
    final protected function stopCanaryReceiver(): void
    {
        $this->receiver = null;
        $this->canaries = [];
        $this->logs = [];
    }

    private function receiver(): OtlpReceiver
    {
        return $this->receiver ??= new OtlpReceiver();
    }

    /**
     * @param list<array{string, string}> $texts what it means to find a canary in a text, and the text
     * @param array<string, string> $knownLeaks
     */
    private function assertCanariesOnlyWhereKnown(array $texts, array $knownLeaks, string $missing): void
    {
        foreach (array_keys($knownLeaks) as $label) {
            if (!isset($this->canaries[$label])) {
                throw new InvalidArgumentException(sprintf(
                    '"%s" is listed as a known leak and is no canary of this test',
                    $label,
                ));
            }
        }

        // the report holds the labels only: it is a log too
        $failures = [];
        foreach ($this->canaries as $label => $secret) {
            $places = [];
            foreach ($texts as [$place, $text]) {
                if (self::holds($text, $secret)) {
                    $places[$place] = true;
                }
            }
            if (!isset($knownLeaks[$label])) {
                foreach (array_keys($places) as $place) {
                    $failures[] = sprintf('The canary "%s" %s', $label, $place);
                }
            } elseif ($places === []) {
                $failures[] = sprintf(
                    'The canary "%s" is listed as a known leak (%s) and %s: remove it from the list, or check '
                    . 'that the test still plants it',
                    $label,
                    $knownLeaks[$label],
                    $missing,
                );
            }
        }

        self::assertSame([], $failures, implode("\n", $failures));
    }

    /**
     * @return array<string, string>
     */
    private static function environmentWithoutOtelSettings(): array
    {
        // one of them, such as a limit on the length of values, could hide a leak
        return array_filter(
            getenv(),
            static fn(string $name): bool => !str_starts_with($name, 'OTEL_')
                && $name !== 'KBC_OTEL_REDACTION',
            ARRAY_FILTER_USE_KEY,
        );
    }

    private static function holds(string $text, string $secret): bool
    {
        $json = (string) json_encode($secret);
        $unescapedJson = (string) json_encode($secret, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        $forms = [
            $secret,
            rawurlencode($secret),
            urlencode($secret),
            substr($json, 1, -1),
            substr($unescapedJson, 1, -1),
        ];
        foreach ($forms as $form) {
            if ($form !== '' && stripos($text, $form) !== false) {
                return true;
            }
        }

        return false;
    }
}

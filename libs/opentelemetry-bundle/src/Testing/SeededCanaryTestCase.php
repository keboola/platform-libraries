<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Testing;

use InvalidArgumentException;
use LogicException;
use Opentelemetry\Proto\Collector\Trace\V1\ExportTraceServiceRequest;
use Opentelemetry\Proto\Trace\V1\Span;
use PHPUnit\Framework\Attributes\After;
use PHPUnit\Framework\TestCase;

/**
 * Proves that secrets do not leave a service in its telemetry: plant canaries, run code in a new PHP process
 * that exports to a receiver of this test, and assert that no canary arrived there.
 *
 * Needs PHPUnit. See README.md and record 0032.
 */
abstract class SeededCanaryTestCase extends TestCase
{
    private const MINIMUM_SECRET_LENGTH = 8;

    private ?PhpWithReceiver $php = null;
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
        // a canary is looked for in the spans, so every one of them must be recorded
        return [
            'OTEL_SDK_DISABLED' => 'false',
            'OTEL_TRACES_EXPORTER' => 'otlp',
            'OTEL_TRACES_SAMPLER' => 'always_on',
        ] + $this->php()->telemetryEnvironment();
    }

    /**
     * Runs PHP in a new process and waits for its end. The process gets the environment of this one without its
     * `OTEL_*` variables, then telemetryEnvironment(), then $environment. `KBC_OTEL_REDACTION` is always `on`, so
     * that a test cannot pass with redaction reduced. Its output counts as logs.
     *
     * @param list<string> $arguments of the `php` command, such as `['bin/console', 'app:import']`
     * @param array<string, string> $environment
     */
    final protected function runPhp(array $arguments, array $environment = []): PhpRun
    {
        $run = $this->php()->run($arguments, $environment + $this->telemetryEnvironment());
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
        return $this->php()->exportedTraces();
    }

    /**
     * @return list<string> the names of the exported spans, in the order of their export
     */
    final protected function exportedSpanNames(): array
    {
        return array_map(static fn(Span $span): string => $span->getName(), $this->php()->exportedSpans());
    }

    /**
     * Fails when a canary is in anything that was exported: spans with their resources and scopes, metrics and
     * log records. It also fails when no span arrived, and when a collected log has an error of OpenTelemetry,
     * such as a failed export, as such a test proves nothing.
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
                str_contains($log, PhpWithReceiver::SDK_ERROR),
                sprintf(
                    'A process logged an error, so telemetry may be missing and this test proves nothing: look for '
                    . '"%s" in its logs',
                    PhpWithReceiver::SDK_ERROR,
                ),
            );
        }

        $texts = [];
        foreach ($this->php()->requests() as $request) {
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
        $this->php = null;
        $this->canaries = [];
        $this->logs = [];
    }

    private function php(): PhpWithReceiver
    {
        return $this->php ??= new PhpWithReceiver();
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

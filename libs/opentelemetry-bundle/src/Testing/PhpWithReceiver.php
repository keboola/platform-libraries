<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Testing;

use Opentelemetry\Proto\Collector\Trace\V1\ExportTraceServiceRequest;
use Opentelemetry\Proto\Trace\V1\Span;
use RuntimeException;

/**
 * PHP processes that export their telemetry to one OTLP receiver.
 *
 * @internal
 */
class PhpWithReceiver
{
    /** How the OpenTelemetry SDK starts the line of an error in its log. */
    public const SDK_ERROR = 'OpenTelemetry: [error]';

    private ?OtlpReceiver $receiver = null;

    /**
     * @return array<string, string>
     */
    public function telemetryEnvironment(): array
    {
        $url = $this->receiver()->url();

        $environment = [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_SDK_DISABLED' => 'false',
            'OTEL_TRACES_EXPORTER' => 'otlp',
            'OTEL_TRACES_SAMPLER' => 'always_on',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $url,
            'OTEL_PHP_LOG_DESTINATION' => 'stderr',
            // a test that passes with redaction reduced proves nothing; the environment wins over php.ini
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
     * Runs `php` with the environment of this process without its `OTEL_*` variables, then telemetryEnvironment(),
     * then $environment, and `KBC_OTEL_REDACTION=on`.
     *
     * @param list<string> $arguments of the `php` command
     * @param array<string, string> $environment
     */
    public function run(array $arguments, array $environment = [], ?string $directory = null): PhpRun
    {
        $errorFile = tmpfile();
        if ($errorFile === false) {
            throw new RuntimeException('Cannot create a temporary file');
        }
        $process = proc_open(
            [PHP_BINARY, ...$arguments],
            [1 => ['pipe', 'w'], 2 => $errorFile],
            $pipes,
            $directory,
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

        return new PhpRun($exitCode, $output, (string) stream_get_contents($errorFile));
    }

    /**
     * @return list<array{path: string, body: string}>
     */
    public function requests(): array
    {
        return $this->receiver()->requests();
    }

    /**
     * @return list<ExportTraceServiceRequest>
     */
    public function exportedTraces(): array
    {
        $traces = [];
        foreach ($this->requests() as $request) {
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
     * @return list<Span> in the order of their export
     */
    public function exportedSpans(): array
    {
        $spans = [];
        foreach ($this->exportedTraces() as $export) {
            foreach ($export->getResourceSpans() as $resourceSpans) {
                foreach ($resourceSpans->getScopeSpans() as $scopeSpans) {
                    foreach ($scopeSpans->getSpans() as $span) {
                        $spans[] = $span;
                    }
                }
            }
        }

        return $spans;
    }

    private function receiver(): OtlpReceiver
    {
        return $this->receiver ??= new OtlpReceiver();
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
}

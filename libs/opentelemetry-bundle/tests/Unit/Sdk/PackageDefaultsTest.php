<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\TestCase;

/**
 * A real process in which the service sets only where to send the data.
 */
class PackageDefaultsTest extends TestCase
{
    private const EXECUTE = 'PDOStatement::execute';

    public function testTheServiceSetsNothing(): void
    {
        $collector = new Collector();

        $result = $this->trace($collector);

        self::assertSame(
            [
                'propagators' => ['traceparent', 'tracestate'],
                'recordsUnsampledCaller' => true,
                'recordsRootClient' => false,
                'recordsNestedClient' => false,
                'requestsDuringWork' => 0,
            ],
            $result,
        );
        // one export at the end, no metrics and no logs
        self::assertSame(['/v1/traces'], $collector->requestPaths());
        $spans = array_column($collector->spans(), null, 'name');
        self::assertArrayNotHasKey('PDO::prepare', $spans);
        self::assertArrayNotHasKey('PDOStatement::fetchAll', $spans);
        self::assertSame(
            'SELECT ? AS value WHERE ? = ?',
            $spans[self::EXECUTE]['attributes']['db.query.text'],
        );
        self::assertStringNotContainsString('SECRET-CANARY', $collector->payload());
    }

    public function testTheEnvironmentOverridesEveryDefault(): void
    {
        $collector = new Collector();

        $result = $this->trace($collector, [
            'OTEL_PROPAGATORS' => 'tracecontext,baggage',
            'OTEL_TRACES_SAMPLER' => 'parentbased_always_on',
            'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY' => 'none',
            'OTEL_BSP_MAX_EXPORT_BATCH_SIZE' => '100',
            'OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS' => 'false',
            'OTEL_METRICS_EXPORTER' => 'otlp',
            'OTEL_LOGS_EXPORTER' => 'otlp',
        ]);

        self::assertSame(['traceparent', 'tracestate', 'baggage'], $result['propagators']);
        self::assertFalse($result['recordsUnsampledCaller']);
        self::assertTrue($result['recordsRootClient']);
        self::assertTrue($result['recordsNestedClient']);
        self::assertSame(6, $result['requestsDuringWork']);
        self::assertContains('/v1/metrics', $collector->requestPaths());
        self::assertContains('/v1/logs', $collector->requestPaths());
        $spans = array_column($collector->spans(), null, 'name');
        self::assertArrayHasKey('PDO::prepare', $spans);
        self::assertArrayHasKey('PDOStatement::fetchAll', $spans);
        self::assertArrayNotHasKey('db.query.text', $spans[self::EXECUTE]['attributes']);
    }

    public function testTheEnvironmentOverridesTheBatchDelay(): void
    {
        $collector = new Collector();

        $result = $this->trace($collector, ['OTEL_BSP_SCHEDULE_DELAY' => '1000']);

        self::assertGreaterThan(1, $result['requestsDuringWork']);
    }

    public function testASmallerQueueFromTheEnvironmentLimitsTheBatch(): void
    {
        $collector = new Collector();

        $result = $this->trace($collector, ['OTEL_BSP_MAX_QUEUE_SIZE' => '300']);

        self::assertSame(2, $result['requestsDuringWork']);
    }

    public function testPhpIniOverridesADefault(): void
    {
        $result = $this->trace(new Collector(), [], ['OTEL_PROPAGATORS=baggage']);

        self::assertSame(['baggage'], $result['propagators']);
    }

    public function testAValueSetAfterComposerOverridesADefault(): void
    {
        $result = $this->trace(new Collector(), ['TEST_RUNTIME_PROPAGATORS' => 'baggage']);

        self::assertSame(['baggage'], $result['propagators']);
    }

    /**
     * @param array<string, string> $environment
     * @param list<string> $iniSettings
     * @return array<string, mixed>
     */
    private function trace(Collector $collector, array $environment = [], array $iniSettings = []): array
    {
        $process = PhpProcess::run(
            'telemetry',
            [
                'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
                'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
                // only the test's own use
                'COLLECTOR_DIRECTORY' => $collector->directory(),
            ] + $environment,
            $iniSettings,
        );
        self::assertSame(0, $process->exitCode, $process->errorOutput);

        return $process->result();
    }
}

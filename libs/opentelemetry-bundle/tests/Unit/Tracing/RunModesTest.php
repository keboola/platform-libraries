<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\TestCase;

/**
 * Traced methods in the processes of a service, with the instrumentation of contrib on.
 */
class RunModesTest extends TestCase
{
    public function testTracesEachUnitOfALoopUnderItsOwnRoot(): void
    {
        [$collector, $process] = $this->runScript(['TEST_MODE' => 'loop']);

        self::assertSame("true\ntrue\n", $process->output);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertCount(6, $collector->spans(), $process->errorOutput);
        foreach (['first', 'second'] as $unit) {
            $this->assertStep($collector, $spans['unit ' . $unit], $unit);
        }
        self::assertNotSame($spans['unit first']['traceId'], $spans['unit second']['traceId']);
    }

    public function testTracesTheWorkOfAMessageUnderItsConsumerSpan(): void
    {
        [$collector, $process] = $this->runScript(['TEST_MODE' => 'consumer']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $consumers = array_values(array_filter(
            $collector->spans(),
            static fn(array $span): bool => $span['kind'] === 'SPAN_KIND_CONSUMER',
        ));
        self::assertSame(['CONSUME stdClass', 'CONSUME stdClass'], array_column($consumers, 'name'));
        foreach (['1', '2'] as $index => $unit) {
            $this->assertStep($collector, $consumers[$index], $unit);
        }
    }

    public function testTracesTheWorkOfACommandUnderItsRoot(): void
    {
        [$collector, $process] = $this->runScript(['TEST_MODE' => 'cron']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertCount(3, $collector->spans());
        $root = array_column($collector->spans(), null, 'name')['app:report'];
        $this->assertStep($collector, $root, 'cron');
    }

    public function testMakesNoSpanForAnAttributeOnAMethodThatContribHooks(): void
    {
        [$collector, $process] = $this->runScript(['TEST_MODE' => 'contrib']);

        self::assertSame("no network in this test\n", $process->output, $process->errorOutput);
        self::assertEqualsCanonicalizing(
            ['io.opentelemetry.contrib.php.symfony_http', 'test'],
            array_column($collector->spans(), 'scope'),
        );
    }

    public function testTraceMethodAddsASpanAroundTheOneOfContrib(): void
    {
        [$collector, $process] = $this->runScript(['TEST_MODE' => 'contrib', 'TEST_TRACE_METHOD' => 'true']);

        self::assertSame("no network in this test\n", $process->output, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'scope');
        self::assertCount(3, $collector->spans());
        $contrib = $spans['io.opentelemetry.contrib.php.symfony_http'];
        $own = $spans['keboola.opentelemetry_bundle.trace_method'];
        // the hooks of the class run before those of its interfaces
        self::assertSame($own['spanId'], $contrib['parentSpanId']);
        self::assertSame('traced request', $own['name']);
        self::assertSame('SPAN_KIND_CLIENT', $contrib['kind']);
    }

    public function testTraceMethodOnTheInterfaceThatContribHooksAddsASpanInsideItsSpan(): void
    {
        [$collector, $process] = $this->runScript(['TEST_MODE' => 'contrib', 'TEST_TRACE_METHOD' => 'interface']);

        self::assertSame("no network in this test\n", $process->output, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'scope');
        self::assertCount(3, $collector->spans());
        self::assertSame(
            $spans['io.opentelemetry.contrib.php.symfony_http']['spanId'],
            $spans['keboola.opentelemetry_bundle.trace_method']['parentSpanId'],
        );
    }

    /**
     * Both spans of the step of one unit: names, kinds and parents.
     *
     * @param array{spanId: string, traceId: string} $root
     */
    private function assertStep(Collector $collector, array $root, string $unit): void
    {
        $spans = array_column(
            array_filter(
                $collector->spans(),
                static fn(array $span): bool => $span['traceId'] === $root['traceId'],
            ),
            null,
            'name',
        );
        $marked = $spans['marked step'];
        self::assertSame($root['spanId'], $marked['parentSpanId']);
        self::assertSame('SPAN_KIND_PRODUCER', $marked['kind']);
        self::assertSame('keboola.opentelemetry_bundle.with_span', $marked['scope']);
        self::assertSame($unit, $marked['attributes']['my-app.unit']);
        $traced = $spans['traced step ' . $unit];
        self::assertSame($marked['spanId'], $traced['parentSpanId']);
        self::assertSame('SPAN_KIND_INTERNAL', $traced['kind']);
        self::assertSame('keboola.opentelemetry_bundle.trace_method', $traced['scope']);
    }

    /**
     * @param array<string, string> $environment
     * @return array{Collector, PhpProcess}
     */
    private function runScript(array $environment): array
    {
        $collector = new Collector();
        $process = PhpProcess::run('run-modes', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
        ]);

        return [$collector, $process];
    }
}

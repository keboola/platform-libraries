<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Process;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class ProcessSpanTest extends TestCase
{
    private const ENV_TRACE_ID = '0af7651916cd43dd8448eb211c80319c';
    private const ENV_SPAN_ID = 'b7ad6b7169203331';
    private const ENV_TRACEPARENT = '00-' . self::ENV_TRACE_ID . '-' . self::ENV_SPAN_ID . '-01';
    private const CARRIER_TRACE_ID = '4bf92f3577b34da6a3ce929d0e0e4736';
    private const CARRIER_SPAN_ID = '00f067aa0ba902b7';
    private const CARRIER_TRACEPARENT = '00-' . self::CARRIER_TRACE_ID . '-' . self::CARRIER_SPAN_ID . '-01';

    public function testContinuesTheTraceOfTheEnvironment(): void
    {
        [$collector, $process] = $this->runScript([
            'TRACEPARENT' => self::ENV_TRACEPARENT,
            'TRACESTATE' => 'vendor=value',
        ]);

        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame(self::ENV_TRACE_ID, self::hex($spans['my-script']['traceId']));
        self::assertSame(self::ENV_SPAN_ID, self::hex($spans['my-script']['parentSpanId']));
        self::assertSame('SPAN_KIND_SERVER', $spans['my-script']['kind']);
        self::assertSame('keboola.opentelemetry_bundle.process', $spans['my-script']['scope']);
        self::assertSame(
            [
                'traceparent' => sprintf(
                    '00-%s-%s-01',
                    self::ENV_TRACE_ID,
                    self::hex($spans['my-script']['spanId']),
                ),
                'tracestate' => 'vendor=value',
            ],
            $process->result()['outgoing'],
        );
    }

    public function testIsTheParentOfTheWorkAndOfTheShutdownFunctionsOfTheScript(): void
    {
        [$collector, $process] = $this->runScript([]);

        $spans = array_column($collector->spans(), null, 'name');
        self::assertCount(3, $collector->spans());
        self::assertSame($spans['my-script']['spanId'], $spans['work']['parentSpanId']);
        self::assertSame($spans['my-script']['spanId'], $spans['cleanup']['parentSpanId']);
        self::assertSame([], $spans['my-script']['status']);
        self::assertSame(0, $process->exitCode);
        // no notice about a scope, and no warning of the SDK
        self::assertSame('', $process->errorOutput);
        self::assertStringStartsWith('{', $process->output);
        self::assertStringEndsWith('}', $process->output);
    }

    public function testStartsANewTraceWithoutAContext(): void
    {
        [$collector] = $this->runScript([]);

        $span = array_column($collector->spans(), null, 'name')['my-script'];
        self::assertSame('', $span['parentSpanId']);
        self::assertMatchesRegularExpression('/^[0-9a-f]{32}$/', self::hex($span['traceId']));
        self::assertNotSame(self::ENV_TRACE_ID, self::hex($span['traceId']));
    }

    public function testTheCarrierWinsOverTheEnvironment(): void
    {
        [$collector] = $this->runScript([
            'TRACEPARENT' => self::ENV_TRACEPARENT,
            'TEST_CARRIER' => (string) json_encode(['traceparent' => self::CARRIER_TRACEPARENT]),
        ]);

        $span = array_column($collector->spans(), null, 'name')['my-script'];
        self::assertSame(self::CARRIER_TRACE_ID, self::hex($span['traceId']));
        self::assertSame(self::CARRIER_SPAN_ID, self::hex($span['parentSpanId']));
    }

    public function testUsesTheEnvironmentWhenTheCarrierHoldsNoValidContext(): void
    {
        [$collector] = $this->runScript([
            'TRACEPARENT' => self::ENV_TRACEPARENT,
            'TEST_CARRIER' => (string) json_encode(['traceparent' => 'malformed']),
        ]);

        $span = array_column($collector->spans(), null, 'name')['my-script'];
        self::assertSame(self::ENV_TRACE_ID, self::hex($span['traceId']));
        self::assertSame(self::ENV_SPAN_ID, self::hex($span['parentSpanId']));
    }

    public static function endProvider(): Generator
    {
        $failed = ['message' => 'PHP fatal error E_ERROR', 'code' => 'STATUS_CODE_ERROR'];

        // PHP does not tell a shutdown function the exit code, so the span says nothing about it
        yield 'exit with a code' => ['exit', 3, []];
        yield 'uncaught exception' => ['exception', 255, $failed];
        yield 'memory limit' => ['memory', 255, $failed];
    }

    /**
     * @param array{code?: string, message?: string} $status
     */
    #[DataProvider('endProvider')]
    public function testKeepsTheExitCodeAndExportsTheSpan(string $end, int $exitCode, array $status): void
    {
        [$collector, $process] = $this->runScript(['TEST_END' => $end]);

        self::assertSame($exitCode, $process->exitCode, $process->errorOutput);
        $span = array_column($collector->spans(), null, 'name')['my-script'];
        self::assertEquals($status, $span['status']);
        self::assertStringNotContainsString('SECRET-CANARY', $collector->payload());
    }

    public function testPassesTheContextOnWithTheSdkDisabled(): void
    {
        [$collector, $process] = $this->runScript([
            'OTEL_SDK_DISABLED' => 'true',
            'TRACEPARENT' => self::ENV_TRACEPARENT,
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame(['traceparent' => self::ENV_TRACEPARENT], $process->result()['outgoing']);
        self::assertSame([], $collector->requestPaths());
        self::assertSame('', $process->errorOutput);
    }

    public function testDoesNothingWhileTracingIsOff(): void
    {
        [$collector, $process] = $this->runScript([
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'false',
            'TRACEPARENT' => self::ENV_TRACEPARENT,
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->requestPaths());
        self::assertSame('', $process->errorOutput);
    }

    /**
     * @param array<string, string> $environment
     * @return array{Collector, PhpProcess}
     */
    private function runScript(array $environment): array
    {
        $collector = new Collector();
        $process = PhpProcess::run('process-span', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
        ]);

        return [$collector, $process];
    }

    /**
     * The collector gives ids in base64, a traceparent holds them in hex.
     */
    private static function hex(string $id): string
    {
        return bin2hex((string) base64_decode($id, true));
    }
}

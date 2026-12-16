<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use OpenTelemetry\API\Trace\SpanKind;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Record 0043 with the real SDK: a client span without a parent is not made, so it has no span to export and no
 * traceparent to send.
 */
class RootClientSuppressionTest extends TestCase
{
    public function testARootClientSpanIsNotMadeAndNothingIsPropagated(): void
    {
        $collector = new Collector();

        $result = $this->trace('root-client', $collector);

        self::assertFalse($result['recording']);
        self::assertFalse($result['valid']);
        self::assertSame([], $result['carrier']);
        self::assertNotContains('root client', $collector->spanNames());
    }

    public function testAnInternalSpanInsideASuppressedRootClientSpanStartsANewTrace(): void
    {
        $collector = new Collector();

        $result = $this->trace('root-client', $collector);

        self::assertTrue($result['internalRecording']);
        self::assertTrue($result['internalValid']);
        $spans = $collector->spans();
        self::assertCount(1, $spans);
        self::assertSame('internal in root client', $spans[0]['name']);
        self::assertEmpty($spans[0]['parentSpanId']);
    }

    public function testAProducerSpanInsideASuppressedRootClientSpanStartsANewTrace(): void
    {
        $collector = new Collector();

        $result = $this->trace('producer-in-root-client', $collector);

        self::assertTrue($result['producerRecording']);
        self::assertTrue($result['producerValid']);
        $spans = $collector->spans();
        self::assertCount(1, $spans);
        self::assertSame('producer', $spans[0]['name']);
        self::assertEmpty($spans[0]['parentSpanId']);
    }

    public function testGuzzleSymfonyHttpClientAndPdoWithoutAParentMakeNoSpan(): void
    {
        $collector = new Collector();

        $this->trace('root-libraries', $collector, ['TEST_URL' => 'http://127.0.0.1:1/']);

        self::assertSame([], $collector->spans());
    }

    public function testAClientSpanInsideALocalSpanIsKeptAndPropagated(): void
    {
        $collector = new Collector();

        $result = $this->trace('local-parent', $collector);

        self::assertTrue($result['recording']);
        self::assertTrue($result['parent']);
        self::assertStringContainsString(self::text($result, 'carrierSpan'), self::traceparent($result));
        self::assertEqualsCanonicalizing(['unit', 'client'], $collector->spanNames());
    }

    public function testAClientSpanInsideARemoteSpanIsKeptAndPropagated(): void
    {
        $collector = new Collector();

        $result = $this->trace('remote-parent', $collector);

        self::assertTrue($result['recording']);
        self::assertStringContainsString(
            '0af7651916cd43dd8448eb211c80319c-' . self::text($result, 'carrierSpan'),
            self::traceparent($result),
        );
        self::assertSame(['client'], $collector->spanNames());
    }

    public function testAClientSpanInsideAClientSpanUnderAJobIsExported(): void
    {
        $collector = new Collector();

        $result = $this->trace('nested-client', $collector);

        self::assertTrue($result['outerRecording']);
        self::assertTrue($result['innerRecording']);
        self::assertEqualsCanonicalizing(['unit', 'outer client', 'inner client'], $collector->spanNames());
    }

    /**
     * @return array<string, array{int}>
     */
    public static function suppressedNestedKinds(): array
    {
        return [
            'server' => [SpanKind::KIND_SERVER],
            'producer' => [SpanKind::KIND_PRODUCER],
            'consumer' => [SpanKind::KIND_CONSUMER],
        ];
    }

    #[DataProvider('suppressedNestedKinds')]
    public function testASpanInsideASpanOfTheSameNonClientKindStaysSuppressed(int $kind): void
    {
        $collector = new Collector();

        $result = $this->trace('nested-same-kind', $collector, ['TEST_KIND' => (string) $kind]);

        self::assertTrue($result['outerRecording']);
        self::assertFalse($result['innerRecording']);
        self::assertEqualsCanonicalizing(['unit', 'outer'], $collector->spanNames());
    }

    public function testAnotherStrategyFromTheEnvironmentWarnsAndTheExportDropsTheSpan(): void
    {
        $collector = new Collector();

        $process = $this->process('root-client', $collector, [
            'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY' => 'spankind',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringContainsString(
            'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY is not kbc_spankind',
            $process->errorOutput,
        );
        $result = $process->result();
        self::assertTrue($result['recording']);
        self::assertNotSame([], $result['carrier']);
        self::assertNotContains('root client', $collector->spanNames());
    }

    public function testTheStrategyOfThePackageDoesNotWarn(): void
    {
        $process = $this->process('root-client', new Collector());

        self::assertSame('', $process->errorOutput);
    }

    /**
     * @param array<string, string> $environment
     * @return array<string, mixed>
     */
    private function trace(string $case, Collector $collector, array $environment = []): array
    {
        $process = $this->process($case, $collector, $environment);
        self::assertSame(0, $process->exitCode, $process->errorOutput);

        return $process->result();
    }

    /**
     * @param array<string, string> $environment
     */
    private function process(string $case, Collector $collector, array $environment = []): PhpProcess
    {
        return PhpProcess::run('root-client', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_CASE' => $case,
        ] + $environment);
    }

    /**
     * @param array<string, mixed> $result
     */
    private static function text(array $result, string $key): string
    {
        self::assertIsString($result[$key]);

        return $result[$key];
    }

    /**
     * @param array<string, mixed> $result
     */
    private static function traceparent(array $result): string
    {
        self::assertIsArray($result['carrier']);
        self::assertIsString($result['carrier']['traceparent'] ?? null);

        return $result['carrier']['traceparent'];
    }
}

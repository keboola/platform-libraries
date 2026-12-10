<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Record 0049 with the real SDK: a local root span and its descendants make at most KBC_OTEL_SPAN_LIMIT spans.
 */
class SpanLimitTest extends TestCase
{
    private const DROPPED = 'keboola.spans_dropped';

    public function testARequestMakesAtMostTheLimitOfSpansWithItsRoot(): void
    {
        $collector = new Collector();

        $this->trace('children', $collector, 5, '3');

        self::assertEqualsCanonicalizing(['request', 'request child 1', 'request child 2'], $collector->spanNames());
    }

    public function testTheRootCarriesTheNumberOfDroppedSpans(): void
    {
        $collector = new Collector();

        $this->trace('children', $collector, 5, '3');

        self::assertSame('3', $this->span($collector, 'request')['attributes'][self::DROPPED] ?? null);
    }

    public function testARequestUnderTheLimitHasNoDroppedCount(): void
    {
        $collector = new Collector();

        $this->trace('children', $collector, 2, '3');

        self::assertCount(3, $collector->spans());
        self::assertArrayNotHasKey(self::DROPPED, $this->span($collector, 'request')['attributes']);
    }

    public function testASpanInsideASuppressedSpanIsSuppressedToo(): void
    {
        $collector = new Collector();

        $result = $this->trace('nested', $collector, 0, '2');

        self::assertFalse($result['overRecording']);
        self::assertFalse($result['underRecording']);
        self::assertSame($result['keptSpan'], $result['underSpan']);
        self::assertEqualsCanonicalizing(['request', 'kept'], $collector->spanNames());
        self::assertSame('2', $this->span($collector, 'request')['attributes'][self::DROPPED] ?? null);
    }

    public function testNoExportedSpanLacksItsParent(): void
    {
        $collector = new Collector();

        $this->trace('nested', $collector, 0, '2');

        $spanIds = array_column($collector->spans(), 'spanId');
        foreach ($collector->spans() as $span) {
            if ($span['parentSpanId'] !== '') {
                self::assertContains($span['parentSpanId'], $spanIds, $span['name']);
            }
        }
    }

    public function testASuppressedSpanPropagatesItsParent(): void
    {
        $collector = new Collector();

        $result = $this->trace('nested', $collector, 0, '2');

        self::assertIsString($result['traceId']);
        self::assertIsString($result['keptSpan']);
        self::assertIsArray($result['carrier']);
        self::assertIsString($result['carrier']['traceparent'] ?? null);
        // the flags keep the sampled bit, whatever else the SDK sets
        self::assertMatchesRegularExpression(
            '/^00-' . $result['traceId'] . '-' . $result['keptSpan'] . '-[0-9a-f][13579bdf]$/',
            $result['carrier']['traceparent'],
        );
    }

    public function testEachRequestHasALimitOfItsOwn(): void
    {
        $collector = new Collector();

        $this->trace('two-requests', $collector, 5, '3');

        self::assertEqualsCanonicalizing(
            ['first', 'first child 1', 'first child 2', 'second', 'second child 1', 'second child 2'],
            $collector->spanNames(),
        );
        self::assertSame('3', $this->span($collector, 'first')['attributes'][self::DROPPED] ?? null);
        self::assertSame('3', $this->span($collector, 'second')['attributes'][self::DROPPED] ?? null);
    }

    public function testSpansAfterTheRootHasEndedStayLimited(): void
    {
        $collector = new Collector();

        $this->trace('after-root-end', $collector, 5, '3');

        self::assertEqualsCanonicalizing(['request', 'request child 1', 'request child 2'], $collector->spanNames());
    }

    public function testAContextWithoutALocalRootHasNoLimit(): void
    {
        $collector = new Collector();

        $this->trace('context-without-root', $collector, 5, '3');

        self::assertCount(6, $collector->spans());
    }

    public function testARootWithARemoteParentHasALimitOfItsOwn(): void
    {
        $collector = new Collector();

        $this->trace('remote-parent', $collector, 5, '3');

        self::assertEqualsCanonicalizing(['request', 'request child 1', 'request child 2'], $collector->spanNames());
        self::assertSame('3', $this->span($collector, 'request')['attributes'][self::DROPPED] ?? null);
    }

    public function testAnUnquotedOffInPhpIniTurnsTheLimitOff(): void
    {
        $collector = new Collector();

        $process = $this->process('children', $collector, 1100, null, ['KBC_OTEL_SPAN_LIMIT=off']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertCount(1101, $collector->spans());
    }

    public function testAnotherSuppressionStrategyWarnsThatThereIsNoLimit(): void
    {
        $collector = new Collector();

        $process = $this->process('children', $collector, 5, '3', [], [
            'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY' => 'spankind',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringContainsString('no span limit', $process->errorOutput);
        self::assertCount(6, $collector->spans());
    }

    public static function noLimitProvider(): Generator
    {
        yield 'zero' => ['0'];
        yield 'off' => ['off'];
    }

    #[DataProvider('noLimitProvider')]
    public function testZeroOrOffTurnsTheLimitOff(string $value): void
    {
        $collector = new Collector();

        $this->trace('children', $collector, 5, $value);

        self::assertCount(6, $collector->spans());
        self::assertArrayNotHasKey(self::DROPPED, $this->span($collector, 'request')['attributes']);
    }

    public function testTheDefaultLimitIs1000(): void
    {
        $collector = new Collector();

        $this->trace('children', $collector, 1100, null);

        self::assertCount(1000, $collector->spans());
        self::assertSame('101', $this->span($collector, 'request')['attributes'][self::DROPPED] ?? null);
    }

    public function testAnInvalidLimitWarnsAndGivesTheDefault(): void
    {
        $collector = new Collector();

        $process = $this->process('children', $collector, 1100, 'many');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringContainsString('KBC_OTEL_SPAN_LIMIT', $process->errorOutput);
        self::assertCount(1000, $collector->spans());
    }

    /**
     * @return array<string, mixed>
     */
    private function trace(string $case, Collector $collector, int $children, ?string $limit): array
    {
        $process = $this->process($case, $collector, $children, $limit);
        self::assertSame(0, $process->exitCode, $process->errorOutput);

        return $process->result();
    }

    /**
     * @param list<string> $iniSettings
     * @param array<string, string> $environment
     */
    private function process(
        string $case,
        Collector $collector,
        int $children,
        ?string $limit,
        array $iniSettings = [],
        array $environment = [],
    ): PhpProcess {
        return PhpProcess::run('span-limit', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_CASE' => $case,
            'TEST_CHILDREN' => (string) $children,
        ] + ($limit === null ? [] : ['KBC_OTEL_SPAN_LIMIT' => $limit]) + $environment, $iniSettings);
    }

    /**
     * @return array{attributes: array<string, mixed>}
     */
    private function span(Collector $collector, string $name): array
    {
        foreach ($collector->spans() as $span) {
            if ($span['name'] === $name) {
                return $span;
            }
        }
        self::fail('No span ' . $name);
    }
}

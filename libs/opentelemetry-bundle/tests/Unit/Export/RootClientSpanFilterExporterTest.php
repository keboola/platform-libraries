<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Generator;
use Keboola\OpenTelemetryBundle\Export\RootClientSpanFilterExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class RootClientSpanFilterExporterTest extends TestCase
{
    public function testDropsASuccessfulRootClientSpan(): void
    {
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

        $inner = new ScriptedSpanExporter([true]);
        self::assertTrue((new RootClientSpanFilterExporter($inner))->export($recorder->finishedSpans())->await());

        self::assertSame(0, $inner->calls, 'an export left with no spans sends no request');
    }

    public function testDropsAFailedRootClientSpanToo(): void
    {
        $recorder = new SpanRecorder();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();

        self::assertSame([], $this->export($recorder));
    }

    /** @return Generator<string, array{0|1|2|3|4}> */
    public static function otherKindProvider(): Generator
    {
        yield 'internal' => [SpanKind::KIND_INTERNAL];
        yield 'server' => [SpanKind::KIND_SERVER];
        yield 'consumer' => [SpanKind::KIND_CONSUMER];
        yield 'producer' => [SpanKind::KIND_PRODUCER];
    }

    /** @param 0|1|2|3|4 $kind */
    #[DataProvider('otherKindProvider')]
    public function testKeepsARootSpanOfAnotherKind(int $kind): void
    {
        $recorder = new SpanRecorder();
        $recorder->span('root', 'app')->setSpanKind($kind)->startSpan()->end();
        $recorder->span('failed root', 'app')->setSpanKind($kind)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();

        self::assertSame(['root', 'failed root'], $this->export($recorder));
    }

    public function testKeepsAClientSpanWithALocalParentWhateverItsStatus(): void
    {
        $recorder = new SpanRecorder();
        $parent = $recorder->span('unit', 'app')->setSpanKind(SpanKind::KIND_INTERNAL)->startSpan();
        $scope = $parent->storeInContext(Context::getCurrent())->activate();
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $recorder->span('failed', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();
        $scope->detach();
        $parent->end();

        self::assertSame(['POST', 'failed', 'unit'], $this->export($recorder));
    }

    public function testKeepsAClientSpanWithARemoteParent(): void
    {
        $recorder = new SpanRecorder();
        $remote = TraceContextPropagator::getInstance()->extract([
            'traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
        ]);
        $recorder->span('POST', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->setParent($remote)->startSpan()->end();

        self::assertSame(['POST'], $this->export($recorder));
    }

    public function testKeepsAClientSpanThatTheRequestOfAWebServerSurrounds(): void
    {
        $recorder = new SpanRecorder();
        $request = $recorder->span('GET /orders', 'http')->setSpanKind(SpanKind::KIND_SERVER)->startSpan();
        $scope = $request->storeInContext(Context::getCurrent())->activate();
        $recorder->span('SELECT', 'pdo')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $scope->detach();
        $request->end();
        // after the request span: a shutdown function, or a call that no request span covers
        $recorder->span('LOCK RELEASE', 'pdo')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

        self::assertSame(['SELECT', 'GET /orders'], $this->export($recorder));
    }

    public function testDropsOnlyTheRootClientSpansOfAMixedBatch(): void
    {
        $recorder = new SpanRecorder();
        $recorder->span('poll', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $recorder->span('CONSUME', 'app')->setSpanKind(SpanKind::KIND_CONSUMER)->startSpan()->end();
        $recorder->span('failed poll', 'http')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();

        self::assertSame(['CONSUME'], $this->export($recorder));
    }

    public function testPassesTheResultOfTheWrappedExporterOn(): void
    {
        $exporter = new RootClientSpanFilterExporter(new ScriptedSpanExporter([false]));

        self::assertFalse($exporter->export((new SpanRecorder())->finishedSpans())->await());
    }

    /**
     * @return list<string>
     */
    private function export(SpanRecorder $recorder): array
    {
        $inner = new ScriptedSpanExporter([true]);

        self::assertTrue((new RootClientSpanFilterExporter($inner))->export($recorder->finishedSpans())->await());

        return array_map(
            static fn(SpanDataInterface $span): string => $span->getName(),
            $inner->batches[0] ?? [],
        );
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use Keboola\OpenTelemetryBundle\Export\DroppedTraceSpanFilterExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use PHPUnit\Framework\TestCase;

class DroppedTraceSpanFilterExporterTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        DroppedTraces::reset();
    }

    protected function tearDown(): void
    {
        DroppedTraces::reset();

        parent::tearDown();
    }

    public function testDropsEverySpanOfADroppedTrace(): void
    {
        $recorder = new SpanRecorder();
        $root = $recorder->span('console')->setSpanKind(SpanKind::KIND_SERVER)->startSpan();
        $scope = $root->storeInContext(Context::getCurrent())->activate();
        $recorder->span('lock acquire')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $recorder->span('failed query')->startSpan()->setStatus(StatusCode::STATUS_ERROR)->end();
        $scope->detach();
        $root->end();
        DroppedTraces::add($root->getContext()->getTraceId());

        $inner = new ScriptedSpanExporter([true]);
        self::assertTrue((new DroppedTraceSpanFilterExporter($inner))->export($recorder->finishedSpans())->await());

        self::assertSame(0, $inner->calls, 'an export left with no spans sends no request');
    }

    public function testKeepsTheSpansOfOtherTraces(): void
    {
        $recorder = new SpanRecorder();
        $dropped = $recorder->span('console')->startSpan();
        $dropped->end();
        $recorder->span('unit')->startSpan()->end();
        DroppedTraces::add($dropped->getContext()->getTraceId());

        $inner = new ScriptedSpanExporter([true]);
        (new DroppedTraceSpanFilterExporter($inner))->export($recorder->finishedSpans())->await();

        self::assertSame(
            ['unit'],
            array_map(static fn(SpanDataInterface $span) => $span->getName(), $inner->batches[0] ?? []),
        );
    }

    public function testKeepsEverythingWhenNoTraceIsDropped(): void
    {
        $recorder = new SpanRecorder();
        $recorder->span('console')->startSpan()->end();

        $inner = new ScriptedSpanExporter([true]);
        (new DroppedTraceSpanFilterExporter($inner))->export($recorder->finishedSpans())->await();

        self::assertCount(1, $inner->batches[0] ?? []);
    }

    public function testDropsASpanThatEndsAfterTheRunSpanWasExported(): void
    {
        $recorder = new SpanRecorder();
        $root = $recorder->span('console')->setSpanKind(SpanKind::KIND_SERVER)->startSpan();
        $scope = $root->storeInContext(Context::getCurrent())->activate();
        $late = $recorder->span('late release')->startSpan();
        $scope->detach();
        $root->end();
        DroppedTraces::add($root->getContext()->getTraceId());

        $inner = new ScriptedSpanExporter([true]);
        $exporter = new DroppedTraceSpanFilterExporter($inner);
        $exporter->export($recorder->finishedSpans())->await();
        $late->end();
        $exporter->export(array_slice($recorder->finishedSpans(), 1))->await();

        self::assertSame(0, $inner->calls);
    }
}

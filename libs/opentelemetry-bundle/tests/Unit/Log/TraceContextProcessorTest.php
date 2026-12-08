<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use DateTimeImmutable;
use Generator;
use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use Keboola\OpenTelemetryBundle\Log\TraceContextProcessor;
use Monolog\Level;
use Monolog\LogRecord;
use OpenTelemetry\API\Trace\TraceFlags;
use OpenTelemetry\SDK\Trace\Sampler\AlwaysOffSampler;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class TraceContextProcessorTest extends TestCase
{
    use ActiveSpan;

    public static function traceFlagsProvider(): Generator
    {
        yield 'sampled span' => [TraceFlags::SAMPLED];
        yield 'unsampled span' => [TraceFlags::DEFAULT];
    }

    #[DataProvider('traceFlagsProvider')]
    public function testAddsIdsOfTheActiveSpanToExtra(int $traceFlags): void
    {
        $record = $this->inSpan(
            fn(): LogRecord => (new TraceContextProcessor())($this->createRecord()),
            traceFlags: $traceFlags,
        );

        self::assertSame(
            ['app' => 'my-app', 'trace_id' => self::TRACE_ID, 'span_id' => self::SPAN_ID],
            $record->extra,
        );
    }

    public function testAddsIdsOfAnSdkSpanDroppedBySampler(): void
    {
        $span = (new TracerProvider([], new AlwaysOffSampler()))->getTracer('test')->spanBuilder('dropped')
            ->startSpan();
        self::assertFalse($span->isRecording());

        $scope = $span->activate();
        try {
            $record = (new TraceContextProcessor())($this->createRecord());
        } finally {
            $scope->detach();
            $span->end();
        }

        self::assertSame(
            [
                'app' => 'my-app',
                'trace_id' => $span->getContext()->getTraceId(),
                'span_id' => $span->getContext()->getSpanId(),
            ],
            $record->extra,
        );
    }

    public function testAddsNoIdsOfADroppedTrace(): void
    {
        DroppedTraces::add(self::TRACE_ID);

        try {
            $record = $this->inSpan(fn(): LogRecord => (new TraceContextProcessor())($this->createRecord()));
        } finally {
            DroppedTraces::reset();
        }

        self::assertSame(['app' => 'my-app'], $record->extra);
    }

    public function testRecordOutsideSpanIsNotChanged(): void
    {
        $record = (new TraceContextProcessor())($this->createRecord());

        self::assertSame(['app' => 'my-app'], $record->extra);
    }

    public function testRecordInInvalidSpanContextIsNotChanged(): void
    {
        $record = $this->inSpan(
            fn(): LogRecord => (new TraceContextProcessor())($this->createRecord()),
            traceId: '00000000000000000000000000000000',
            spanId: '0000000000000000',
        );

        self::assertSame(['app' => 'my-app'], $record->extra);
    }

    private function createRecord(): LogRecord
    {
        return new LogRecord(
            datetime: new DateTimeImmutable('2026-01-02T03:04:05+00:00'),
            channel: 'app',
            level: Level::Info,
            message: 'Hello',
            extra: ['app' => 'my-app'],
        );
    }
}

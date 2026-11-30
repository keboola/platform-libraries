<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use DateTimeImmutable;
use Keboola\OpenTelemetryBundle\Log\MovesTraceContextToRoot;
use Monolog\Formatter\JsonFormatter;
use Monolog\Level;
use Monolog\LogRecord;
use PHPUnit\Framework\TestCase;

class MovesTraceContextToRootTest extends TestCase
{
    use ActiveSpan;

    public function testOtherFormatterGetsIdsAtRoot(): void
    {
        $formatter = new class extends JsonFormatter {
            use MovesTraceContextToRoot;
        };
        $record = new LogRecord(
            datetime: new DateTimeImmutable('2026-01-02T03:04:05+00:00'),
            channel: 'app',
            level: Level::Info,
            message: 'Hello',
            extra: ['app' => 'my-app', 'trace_id' => self::TRACE_ID, 'span_id' => self::SPAN_ID],
        );

        $decoded = json_decode($formatter->format($record), true, flags: JSON_THROW_ON_ERROR);

        self::assertIsArray($decoded);
        self::assertSame(self::TRACE_ID, $decoded['trace_id']);
        self::assertSame(self::SPAN_ID, $decoded['span_id']);
        self::assertSame(['app' => 'my-app'], $decoded['extra']);
    }
}

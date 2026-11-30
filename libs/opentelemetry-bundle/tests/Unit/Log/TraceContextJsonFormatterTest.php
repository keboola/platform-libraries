<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use DateTimeImmutable;
use Keboola\OpenTelemetryBundle\Log\TraceContextJsonFormatter;
use Keboola\OpenTelemetryBundle\Log\TraceContextProcessor;
use Monolog\Formatter\JsonFormatter;
use Monolog\Level;
use Monolog\LogRecord;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use stdClass;

class TraceContextJsonFormatterTest extends TestCase
{
    use ActiveSpan;

    public function testMovesIdsFromExtraToRoot(): void
    {
        $formatted = (new TraceContextJsonFormatter())->format($this->createRecordWithIds(['app' => 'my-app']));

        $decoded = $this->decode($formatted);
        self::assertSame(self::TRACE_ID, $decoded['trace_id']);
        self::assertSame(self::SPAN_ID, $decoded['span_id']);
        self::assertSame(['app' => 'my-app'], $decoded['extra']);
        self::assertSame('Hello', $decoded['message']);
        self::assertStringEndsWith("}\n", $formatted);
    }

    public function testExtraEmptiedByTheMoveStaysAnObject(): void
    {
        $formatted = (new TraceContextJsonFormatter())->format($this->createRecordWithIds([]));

        self::assertStringContainsString('"extra":{}', $formatted);
    }

    public function testExtraEmptiedByTheMoveIsDroppedWhenEmptyExtraIsIgnored(): void
    {
        $formatted = (new TraceContextJsonFormatter(ignoreEmptyContextAndExtra: true))
            ->format($this->createRecordWithIds([]));

        self::assertArrayNotHasKey('extra', $this->decode($formatted));
    }

    public function testRecordKeepsItsIdsAfterFormatting(): void
    {
        $record = $this->createRecordWithIds([]);

        (new TraceContextJsonFormatter())->format($record);

        self::assertSame(['trace_id' => self::TRACE_ID, 'span_id' => self::SPAN_ID], $record->extra);
    }

    public function testRecordWithoutIdsIsFormattedAsByPlainJsonFormatter(): void
    {
        $record = $this->createRecord(['app' => 'my-app']);

        self::assertSame(
            (new JsonFormatter())->format($record),
            (new TraceContextJsonFormatter())->format($record),
        );
    }

    public function testActiveSpanAtFormatTimeIsIgnored(): void
    {
        $formatted = $this->inSpan(
            fn(): string => (new TraceContextJsonFormatter())->format($this->createRecord([])),
        );

        $decoded = $this->decode($formatted);
        self::assertArrayNotHasKey('trace_id', $decoded);
        self::assertArrayNotHasKey('span_id', $decoded);
    }

    public function testMovesIdsToRootInJsonBatch(): void
    {
        $formatted = (new TraceContextJsonFormatter())->formatBatch([
            $this->createRecordWithIds([]),
            $this->createRecord([]),
        ]);

        // decoded as objects, so that "{}" and "[]" differ
        $decoded = json_decode($formatted, flags: JSON_THROW_ON_ERROR);
        self::assertIsArray($decoded);
        self::assertCount(2, $decoded);
        $this->assertLineHasIds($decoded[0]);
        $this->assertLineHasNoIds($decoded[1]);
    }

    public function testMovesIdsToRootInNewlineBatch(): void
    {
        $formatted = (new TraceContextJsonFormatter(JsonFormatter::BATCH_MODE_NEWLINES))->formatBatch([
            $this->createRecordWithIds([]),
            $this->createRecord([]),
            $this->createRecordWithIds([]),
        ]);

        $lines = array_map(
            fn(string $line): mixed => json_decode($line, flags: JSON_THROW_ON_ERROR),
            explode("\n", $formatted),
        );
        self::assertCount(3, $lines);
        $this->assertLineHasIds($lines[0]);
        $this->assertLineHasNoIds($lines[1]);
        $this->assertLineHasIds($lines[2]);
    }

    public function testExceptionHasStackTraceByDefault(): void
    {
        $previous = new RuntimeException('Cause');
        $exception = new RuntimeException('Failure', 0, $previous);

        $formatted = (new TraceContextJsonFormatter())->format(
            $this->createRecord([], ['exception' => $exception]),
        );

        $context = $this->decode($formatted)['context'];
        self::assertIsArray($context);
        self::assertIsArray($context['exception']);
        self::assertSame($exception->getTraceAsString(), $context['exception']['trace']);
        self::assertIsArray($context['exception']['previous']);
        self::assertSame($previous->getTraceAsString(), $context['exception']['previous']['trace']);
    }

    public function testStackTraceCanBeTurnedOff(): void
    {
        $formatted = (new TraceContextJsonFormatter(includeStacktraces: false))->format(
            $this->createRecord([], ['exception' => new RuntimeException('Failure')]),
        );

        $context = $this->decode($formatted)['context'];
        self::assertIsArray($context);
        self::assertIsArray($context['exception']);
        self::assertArrayNotHasKey('trace', $context['exception']);
    }

    private function assertLineHasIds(mixed $line): void
    {
        self::assertInstanceOf(stdClass::class, $line);
        $fields = get_object_vars($line);
        self::assertSame(self::TRACE_ID, $fields['trace_id'] ?? null);
        self::assertSame(self::SPAN_ID, $fields['span_id'] ?? null);
        self::assertEquals(new stdClass(), $fields['extra']);
        self::assertEquals(new stdClass(), $fields['context']);
    }

    private function assertLineHasNoIds(mixed $line): void
    {
        self::assertInstanceOf(stdClass::class, $line);
        $fields = get_object_vars($line);
        self::assertArrayNotHasKey('trace_id', $fields);
        self::assertArrayNotHasKey('span_id', $fields);
        self::assertEquals(new stdClass(), $fields['extra']);
        self::assertEquals(new stdClass(), $fields['context']);
    }

    /**
     * @param array<string, mixed> $extra
     */
    private function createRecordWithIds(array $extra): LogRecord
    {
        return $this->inSpan(
            fn(): LogRecord => (new TraceContextProcessor())($this->createRecord($extra)),
        );
    }

    /**
     * @param array<string, mixed> $extra
     * @param array<string, mixed> $context
     */
    private function createRecord(array $extra, array $context = []): LogRecord
    {
        return new LogRecord(
            datetime: new DateTimeImmutable('2026-01-02T03:04:05+00:00'),
            channel: 'app',
            level: Level::Info,
            message: 'Hello',
            context: $context,
            extra: $extra,
        );
    }

    /**
     * @return array<mixed>
     */
    private function decode(string $json): array
    {
        $decoded = json_decode($json, true, flags: JSON_THROW_ON_ERROR);
        self::assertIsArray($decoded);

        return $decoded;
    }
}

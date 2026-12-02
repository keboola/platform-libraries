<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use DateTimeImmutable;
use Generator;
use Keboola\OpenTelemetryBundle\Log\TraceContextFormatter;
use LogicException;
use Monolog\Formatter\JsonFormatter;
use Monolog\Level;
use Monolog\LogRecord;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use stdClass;

/**
 * @phpstan-type ConstructorArguments array{}|array{1|2}|array{1|2, bool, bool, bool}
 * @phpstan-type Call array{string, list<mixed>}
 */
class TraceContextFormatterTest extends TestCase
{
    private const TRACE_ID = '0af7651916cd43dd8448eb211c80319c';
    private const SPAN_ID = 'b7ad6b7169203331';
    private const IDS = ['trace_id' => self::TRACE_ID, 'span_id' => self::SPAN_ID];

    /**
     * @return array<string, LogRecord>
     */
    private static function records(): array
    {
        $time = new DateTimeImmutable('2026-01-02T03:04:05.123456+00:00');
        $exception = new RuntimeException('outer "x/y" ž', 5, new LogicException('inner', 7));

        return [
            'no ids, empty' => new LogRecord($time, 'app', Level::Info, 'm'),
            'no ids, exception' => new LogRecord(
                $time,
                'app',
                Level::Error,
                'm',
                ['exception' => $exception],
                ['app' => 'x'],
            ),
            'ids only' => new LogRecord($time, 'app', Level::Info, 'm/ž', [], self::IDS),
            'ids, exception, other extra' => new LogRecord(
                $time,
                'app',
                Level::Error,
                'm',
                ['exception' => $exception, 'k' => ['a' => 1.0, 'b' => null]],
                ['app' => 'x'] + self::IDS + ['z' => [1, 2]],
            ),
            'ids between other extra' => new LogRecord(
                $time,
                'app',
                Level::Warning,
                'm',
                ['k' => 'v'],
                ['a' => 1, 'trace_id' => self::TRACE_ID, 'b' => 2, 'span_id' => self::SPAN_ID],
            ),
            'one id only' => new LogRecord($time, 'app', Level::Info, 'm', [], ['trace_id' => self::TRACE_ID]),
            'ids that are not strings' => new LogRecord(
                $time,
                'app',
                Level::Info,
                'm',
                [],
                ['trace_id' => 123, 'span_id' => null],
            ),
            'deep context' => new LogRecord(
                $time,
                'app',
                Level::Info,
                'm',
                ['l1' => ['l2' => ['l3' => ['l4' => 'x']]]],
                self::IDS,
            ),
        ];
    }

    /**
     * @return Generator<string, array{class-string<JsonFormatter>, ConstructorArguments, list<Call>}>
     */
    public static function formatterProvider(): Generator
    {
        $configs = ['defaults' => [[], []]];
        foreach ([JsonFormatter::BATCH_MODE_JSON, JsonFormatter::BATCH_MODE_NEWLINES] as $batchMode) {
            foreach ([true, false] as $appendNewline) {
                foreach ([true, false] as $ignoreEmpty) {
                    foreach ([true, false] as $stackTraces) {
                        $name = sprintf(
                            'arguments %d/%d/%d/%d',
                            $batchMode,
                            $appendNewline,
                            $ignoreEmpty,
                            $stackTraces,
                        );
                        $configs[$name] = [[$batchMode, $appendNewline, $ignoreEmpty, $stackTraces], []];
                    }
                }
            }
        }
        $configs['pretty print'] = [[], [['setJsonPrettyPrint', [true]]]];
        $configs['pretty print, new lines'] = [
            [JsonFormatter::BATCH_MODE_NEWLINES],
            [['setJsonPrettyPrint', [true]]],
        ];
        $configs['max depth 2'] = [[], [['setMaxNormalizeDepth', [2]]]];
        $configs['max items 1'] = [[], [['setMaxNormalizeItemCount', [1]]]];

        foreach ([JsonFormatter::class, StringTraceJsonFormatter::class, AppendingJsonFormatter::class] as $class) {
            foreach ($configs as $name => [$arguments, $calls]) {
                yield $class . ', ' . $name => [$class, $arguments, $calls];
            }
        }
    }

    /**
     * @param class-string<JsonFormatter> $class
     * @param ConstructorArguments $arguments
     * @param list<Call> $calls
     */
    private static function inner(string $class, array $arguments, array $calls, bool $oracle = false): JsonFormatter
    {
        $formatter = $oracle
            ? self::oracleOf($class, $arguments)
            : new $class(...$arguments);
        foreach ($calls as [$method, $callArguments]) {
            $formatter->$method(...$callArguments);
        }

        return $formatter;
    }

    /**
     * @param class-string<JsonFormatter> $class
     * @param ConstructorArguments $arguments
     */
    private static function oracleOf(string $class, array $arguments): JsonFormatter
    {
        return match ($class) {
            JsonFormatter::class => new class (...$arguments) extends JsonFormatter {
                use RootIdsOracle;
            },
            StringTraceJsonFormatter::class => new class (...$arguments) extends StringTraceJsonFormatter {
                use RootIdsOracle;
            },
            default => new class (...$arguments) extends AppendingJsonFormatter {
                use RootIdsOracle;
            },
        };
    }

    /**
     * @param class-string<JsonFormatter> $class
     * @param ConstructorArguments $arguments
     * @param list<Call> $calls
     */
    #[DataProvider('formatterProvider')]
    public function testFormatsLikeTheInnerFormatterWithTheIdsAtTheRoot(
        string $class,
        array $arguments,
        array $calls,
    ): void {
        $inner = self::inner($class, $arguments, $calls);
        $oracle = self::inner($class, $arguments, $calls, true);
        $formatter = new TraceContextFormatter($inner);

        foreach (self::records() as $name => $record) {
            self::assertSame($oracle->format($record), $formatter->format($record), 'single: ' . $name);
            if (!is_string($record->extra['trace_id'] ?? null) && !is_string($record->extra['span_id'] ?? null)) {
                self::assertSame($inner->format($record), $formatter->format($record), 'untouched: ' . $name);
            }
        }

        $records = array_values(self::records());
        self::assertSame($oracle->formatBatch($records), $formatter->formatBatch($records), 'batch');
        self::assertSame($oracle->formatBatch([]), $formatter->formatBatch([]), 'empty batch');
        $withoutIds = array_values(array_filter(
            $records,
            static fn(LogRecord $record): bool => !is_string($record->extra['trace_id'] ?? null)
                && !is_string($record->extra['span_id'] ?? null),
        ));
        self::assertSame($inner->formatBatch($withoutIds), $formatter->formatBatch($withoutIds), 'batch without ids');
    }

    public function testIdsAreAtTheRootOnceAndNotInExtra(): void
    {
        $record = self::records()['ids, exception, other extra'];

        $json = (new TraceContextFormatter(new JsonFormatter()))->format($record);
        $line = json_decode($json, flags: JSON_THROW_ON_ERROR);

        self::assertInstanceOf(stdClass::class, $line);
        self::assertSame(self::TRACE_ID, $line->trace_id);
        self::assertSame(self::SPAN_ID, $line->span_id);
        self::assertInstanceOf(stdClass::class, $line->extra);
        self::assertObjectNotHasProperty('trace_id', $line->extra);
        self::assertObjectNotHasProperty('span_id', $line->extra);
        self::assertEquals((object) ['app' => 'x', 'z' => [1, 2]], $line->extra);
        self::assertSame(1, substr_count($json, self::TRACE_ID));
    }

    public function testDoesNotChangeTheRecord(): void
    {
        $record = self::records()['ids only'];

        (new TraceContextFormatter(new JsonFormatter()))->format($record);

        self::assertSame(self::IDS, $record->extra);
    }

    public function testIdsAreEscapedLikeAnyOtherValue(): void
    {
        $record = new LogRecord(
            new DateTimeImmutable('2026-01-02T03:04:05+00:00'),
            'app',
            Level::Info,
            'm',
            [],
            ['trace_id' => "a/\"b\n", 'span_id' => 'ž'],
        );

        $line = (new TraceContextFormatter(new JsonFormatter()))->format($record);

        $decoded = json_decode($line, true, flags: JSON_THROW_ON_ERROR);
        self::assertIsArray($decoded);
        self::assertSame("a/\"b\n", $decoded['trace_id']);
        self::assertSame('ž', $decoded['span_id']);
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function validShapeProvider(): Generator
    {
        yield 'output without a newline' => [FixedShapeJsonFormatter::NO_NEWLINE];
        yield 'output with trailing whitespace trimmed' => [FixedShapeJsonFormatter::RTRIM];
    }

    #[DataProvider('validShapeProvider')]
    public function testOutputWithoutANewlineGetsTheIdsAtTheRoot(string $shape): void
    {
        $formatter = new TraceContextFormatter(new FixedShapeJsonFormatter($shape));
        $record = self::records()['ids, exception, other extra'];

        $single = json_decode($formatter->format($record), true, flags: JSON_THROW_ON_ERROR);
        self::assertIsArray($single);
        self::assertSame(self::TRACE_ID, $single['trace_id']);
        self::assertSame(self::SPAN_ID, $single['span_id']);
        self::assertIsArray($single['extra']);
        self::assertArrayNotHasKey('trace_id', $single['extra']);

        foreach ([JsonFormatter::BATCH_MODE_NEWLINES, JsonFormatter::BATCH_MODE_JSON] as $mode) {
            $inner = new FixedShapeJsonFormatter($shape, $mode);
            $batch = (new TraceContextFormatter($inner))->formatBatch([$record, $record]);
            $decoded = $mode === JsonFormatter::BATCH_MODE_JSON
                ? json_decode($batch, true, flags: JSON_THROW_ON_ERROR)
                : array_map(
                    static fn(string $line): mixed => json_decode($line, true, flags: JSON_THROW_ON_ERROR),
                    explode("\n", $batch),
                );
            self::assertIsArray($decoded);
            self::assertCount(2, $decoded);
            foreach ($decoded as $line) {
                self::assertIsArray($line);
                self::assertSame(self::TRACE_ID, $line['trace_id']);
                self::assertIsArray($line['extra']);
                self::assertArrayNotHasKey('trace_id', $line['extra']);
            }
        }
    }

    public function testEmptyObjectGetsTheIdsWithoutALeadingComma(): void
    {
        $formatter = new TraceContextFormatter(new FixedShapeJsonFormatter(FixedShapeJsonFormatter::EMPTY_OBJECT));

        self::assertSame(
            '{"trace_id":"' . self::TRACE_ID . '","span_id":"' . self::SPAN_ID . "\"}\n",
            $formatter->format(self::records()['ids only']),
        );
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function unsupportedShapeProvider(): Generator
    {
        yield 'carriage return before the newline' => [FixedShapeJsonFormatter::CRLF];
        yield 'list at the root' => [FixedShapeJsonFormatter::LIST];
    }

    #[DataProvider('unsupportedShapeProvider')]
    public function testOutputThatIsNoJsonObjectKeepsTheIdsInExtra(string $shape): void
    {
        $inner = new FixedShapeJsonFormatter($shape, JsonFormatter::BATCH_MODE_NEWLINES);
        $formatter = new TraceContextFormatter($inner);
        $record = self::records()['ids, exception, other extra'];

        self::assertSame($inner->format($record), $formatter->format($record));

        $batch = $formatter->formatBatch([$record, $record]);
        self::assertSame(2, substr_count($batch, self::TRACE_ID));
        self::assertSame(2, substr_count($batch, rtrim($inner->format($record))));
    }
}

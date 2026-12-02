<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use DateTimeImmutable;
use Keboola\OpenTelemetryBundle\Log\TraceContextFormatter;
use Keboola\OpenTelemetryBundle\Log\TraceContextFormatterConfigurator;
use Monolog\Formatter\FormatterInterface;
use Monolog\Formatter\JsonFormatter;
use Monolog\Formatter\LineFormatter;
use Monolog\Handler\HandlerInterface;
use Monolog\Handler\NullHandler;
use Monolog\Handler\TestHandler;
use Monolog\Level;
use Monolog\LogRecord;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;

class TraceContextFormatterConfiguratorTest extends TestCase
{
    public function testWrapsTheJsonFormatterOfTheHandler(): void
    {
        $handler = new TestHandler();
        $formatter = new JsonFormatter();
        $handler->setFormatter($formatter);

        (new TraceContextFormatterConfigurator())($handler);

        self::assertInstanceOf(TraceContextFormatter::class, $handler->getFormatter());
        self::assertSame(
            (new TraceContextFormatter($formatter))->format($this->record()),
            $handler->getFormatter()->format($this->record()),
        );
    }

    public function testLeavesOtherFormattersAlone(): void
    {
        $other = new class implements FormatterInterface {
            public function format(LogRecord $record): string
            {
                return $record->message;
            }

            public function formatBatch(array $records): string
            {
                return '';
            }
        };

        foreach ([new LineFormatter(), $other] as $formatter) {
            $handler = new TestHandler();
            $handler->setFormatter($formatter);

            (new TraceContextFormatterConfigurator())($handler);

            self::assertSame($formatter, $handler->getFormatter());
        }
    }

    public function testIgnoresAHandlerWithoutAFormatter(): void
    {
        (new TraceContextFormatterConfigurator())(new NullHandler());

        $this->expectNotToPerformAssertions();
    }

    public function testRunsTheConfiguratorOfTheHandlerFirst(): void
    {
        $seen = [];
        $original = static function (HandlerInterface $handler) use (&$seen): void {
            self::assertInstanceOf(TestHandler::class, $handler);
            $seen[] = $handler->getFormatter()::class;
            $formatter = $handler->getFormatter();
            self::assertInstanceOf(JsonFormatter::class, $formatter);
            $formatter->includeStacktraces();
        };
        $handler = new TestHandler();
        $handler->setFormatter(new JsonFormatter());

        (new TraceContextFormatterConfigurator($original))($handler);

        self::assertSame([JsonFormatter::class], $seen);
        $line = $handler->getFormatter()->format($this->record(new RuntimeException('x')));
        self::assertIsString($line);
        self::assertStringContainsString('"trace":', $line);
    }

    public function testDoesNotWrapAWrapper(): void
    {
        $handler = new TestHandler();
        $handler->setFormatter(new JsonFormatter());
        $configurator = new TraceContextFormatterConfigurator();

        $configurator($handler);
        $wrapper = $handler->getFormatter();
        $configurator($handler);

        self::assertSame($wrapper, $handler->getFormatter());
    }

    private function record(?Throwable $exception = null): LogRecord
    {
        return new LogRecord(
            new DateTimeImmutable('2026-01-02T03:04:05+00:00'),
            'app',
            Level::Error,
            'm',
            $exception === null ? [] : ['exception' => $exception],
            ['trace_id' => '0af7651916cd43dd8448eb211c80319c', 'span_id' => 'b7ad6b7169203331'],
        );
    }
}

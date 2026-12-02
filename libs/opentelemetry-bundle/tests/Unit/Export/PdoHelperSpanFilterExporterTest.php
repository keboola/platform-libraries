<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Generator;
use Keboola\OpenTelemetryBundle\Export\PdoHelperSpanFilterExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class PdoHelperSpanFilterExporterTest extends TestCase
{
    use SetsEnvironment;

    private const PDO_SCOPE = 'io.opentelemetry.contrib.php.pdo';
    private const DISTRIBUTE = 'OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS';
    private const SWITCH = 'KBC_OTEL_PDO_DROP_HELPER_SPANS';

    public function testDropsSuccessfulHelperSpans(): void
    {
        $this->setEnvironment(self::DISTRIBUTE, 'true');
        $recorder = new SpanRecorder();
        $recorder->span('PDO::prepare', self::PDO_SCOPE)->startSpan()->end();
        $recorder->span('PDOStatement::execute', self::PDO_SCOPE)->startSpan()->end();
        $recorder->span('PDOStatement::fetchAll', self::PDO_SCOPE)->startSpan()
            ->setStatus(StatusCode::STATUS_OK)
            ->end();
        $recorder->span('PDO::query', self::PDO_SCOPE)->startSpan()->end();

        self::assertSame(['PDOStatement::execute', 'PDO::query'], $this->export($recorder));
    }

    public function testKeepsFailedHelperSpans(): void
    {
        $this->setEnvironment(self::DISTRIBUTE, 'true');
        $recorder = new SpanRecorder();
        $recorder->span('PDO::prepare', self::PDO_SCOPE)->startSpan()->setStatus(StatusCode::STATUS_ERROR)->end();
        $recorder->span('PDOStatement::fetchAll', self::PDO_SCOPE)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();

        self::assertSame(['PDO::prepare', 'PDOStatement::fetchAll'], $this->export($recorder));
    }

    public function testKeepsSpansOfOtherInstrumentations(): void
    {
        $this->setEnvironment(self::DISTRIBUTE, 'true');
        $recorder = new SpanRecorder();
        $recorder->span('PDO::prepare', 'my-app')->startSpan()->end();
        $recorder->span('PDOStatement::fetchAll', 'io.opentelemetry.contrib.php.doctrine')->startSpan()->end();

        self::assertSame(['PDO::prepare', 'PDOStatement::fetchAll'], $this->export($recorder));
    }

    public static function disabledProvider(): Generator
    {
        yield 'switched off' => ['true', 'false'];
        yield 'switched off with "off"' => ['true', 'OFF'];
        yield 'switched off with "0"' => ['true', '0'];
        yield 'statement is not copied to the execute span' => ['false', 'true'];
    }

    #[DataProvider('disabledProvider')]
    public function testKeepsEverythingWhenDisabled(string $distribute, string $switch): void
    {
        $this->setEnvironment(self::DISTRIBUTE, $distribute);
        $this->setEnvironment(self::SWITCH, $switch);
        $recorder = new SpanRecorder();
        $recorder->span('PDO::prepare', self::PDO_SCOPE)->startSpan()->end();
        $recorder->span('PDOStatement::fetchAll', self::PDO_SCOPE)->startSpan()->end();

        self::assertSame(['PDO::prepare', 'PDOStatement::fetchAll'], $this->export($recorder));
    }

    public function testPassesTheResultOfTheWrappedExporterOn(): void
    {
        $exporter = new PdoHelperSpanFilterExporter(new ScriptedSpanExporter([false]));

        self::assertFalse($exporter->export((new SpanRecorder())->finishedSpans())->await());
    }

    /**
     * @return list<string>
     */
    private function export(SpanRecorder $recorder): array
    {
        $inner = new ScriptedSpanExporter([true]);

        self::assertTrue((new PdoHelperSpanFilterExporter($inner))->export($recorder->finishedSpans())->await());

        return array_map(static fn(SpanDataInterface $span): string => $span->getName(), $inner->batches[0]);
    }
}

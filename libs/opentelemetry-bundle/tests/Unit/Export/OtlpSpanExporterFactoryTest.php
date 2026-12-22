<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Sdk\ExportSettings;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use Keboola\OpenTelemetryBundle\Tests\Support\StalledServer;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use PHPUnit\Framework\TestCase;

class OtlpSpanExporterFactoryTest extends TestCase
{
    use SetsEnvironment;

    protected function setUp(): void
    {
        parent::setUp();
        $this->clearSharedPause();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_TIMEOUT', '200');
        // the settings are read once, and the tests set them after that
        ExportSettings::reset();
    }

    protected function tearDown(): void
    {
        $this->clearSharedPause();
        ExportSettings::reset();
        Logging::reset();
        parent::tearDown();
    }

    private function clearSharedPause(): void
    {
        if (function_exists('apcu_enabled') && apcu_enabled()) {
            apcu_clear_cache();
        }
    }

    public function testExportsFilteredAndRedactedSpans(): void
    {
        $collector = new Collector();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $collector->url());
        $this->setEnvironment('OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS', 'true');
        $recorder = new SpanRecorder();
        $recorder->span('PDO::prepare', 'io.opentelemetry.contrib.php.pdo')->startSpan()->end();
        $parent = $recorder->span('unit')->startSpan();
        $recorder->span('GET')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setParent($parent->storeInContext(Context::getRoot()))
            ->setAttribute('url.full', 'http://user:SECRET-CANARY@host.test/jobs?token=SECRET-CANARY')
            ->startSpan()
            ->end();
        $parent->end();
        $recorder->span('POST')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();

        self::assertTrue((new OtlpSpanExporterFactory())->create()->export($recorder->finishedSpans())->await());

        self::assertSame(['/v1/traces'], $collector->requestPaths());
        self::assertEqualsCanonicalizing(['GET', 'unit'], $collector->spanNames());
        self::assertStringNotContainsString('SECRET-CANARY', $collector->payload());
    }

    public function testSendsNoRequestForRootClientSpans(): void
    {
        $collector = new Collector();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $collector->url());
        $recorder = new SpanRecorder();
        $recorder->span('POST')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $recorder->span('GET')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR)
            ->end();

        self::assertTrue((new OtlpSpanExporterFactory())->create()->export($recorder->finishedSpans())->await());

        self::assertSame([], $collector->requestPaths());
    }

    public function testBrokenUtf8DoesNotLoseTheBatch(): void
    {
        $collector = new Collector();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $collector->url());
        $recorder = new SpanRecorder();
        $recorder->span("name \xC3")->startSpan()
            ->addEvent("event \xC3")
            ->setStatus(StatusCode::STATUS_ERROR, "status \xC3")
            ->end();

        self::assertTrue((new OtlpSpanExporterFactory())->create()->export($recorder->finishedSpans())->await());

        self::assertSame(['name ?'], $collector->spanNames());
        self::assertStringContainsString('event ?', $collector->payload());
        self::assertStringContainsString('status ?', $collector->payload());
    }

    public function testABatchWithNothingToSendIsNoSuccess(): void
    {
        $server = new StalledServer();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $server->url());
        Logging::setLogWriter(new ArrayLogWriter());
        $work = new SpanRecorder();
        $work->span('work')->startSpan()->end();
        $poll = new SpanRecorder();
        $poll->span('GET')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan()->end();
        $exporter = (new OtlpSpanExporterFactory())->create();

        for ($i = 0; $i < 3; $i++) {
            self::assertFalse($exporter->export($work->finishedSpans())->await());
            self::assertTrue($exporter->export($poll->finishedSpans())->await());
        }

        self::assertSame(2, $server->countConnections());
    }

    public function testWaitsTwiceForAStalledCollectorAndThenPauses(): void
    {
        $server = new StalledServer();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $server->url());
        Logging::setLogWriter(new ArrayLogWriter());
        $recorder = new SpanRecorder();
        $recorder->span('work')->startSpan()->end();
        $exporter = (new OtlpSpanExporterFactory())->create();

        $start = hrtime(true);
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        $two = (hrtime(true) - $start) / 1_000_000_000;
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        $three = (hrtime(true) - $start) / 1_000_000_000;

        self::assertGreaterThanOrEqual(0.38, $two);
        self::assertLessThan(0.9, $two);
        self::assertLessThan($two + 0.05, $three);
        self::assertSame(2, $server->countConnections());
    }

    public function testWithTheBreakerOffEveryExportWaitsForAStalledCollector(): void
    {
        $server = new StalledServer();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $server->url());
        $this->setEnvironment('KBC_OTEL_EXPORT_BREAKER', 'off');
        Logging::setLogWriter(new ArrayLogWriter());
        $recorder = new SpanRecorder();
        $recorder->span('work')->startSpan()->end();
        $exporter = (new OtlpSpanExporterFactory())->create();

        $start = hrtime(true);
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        $both = (hrtime(true) - $start) / 1_000_000_000;

        self::assertSame(2, $server->countConnections());
        // the bounded transport still applies: 200 ms each, no retries
        self::assertGreaterThanOrEqual(0.38, $both);
        self::assertLessThan(0.9, $both);
    }

    public function testThePauseComesFromTheEnvironment(): void
    {
        $server = new StalledServer();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $server->url());
        $this->setEnvironment('KBC_OTEL_EXPORT_BREAKER_PAUSE', '1');
        Logging::setLogWriter(new ArrayLogWriter());
        $recorder = new SpanRecorder();
        $recorder->span('work')->startSpan()->end();
        $exporter = (new OtlpSpanExporterFactory())->create();

        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        self::assertSame(2, $server->countConnections());

        usleep(1_100_000);
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        self::assertSame(1, $server->countConnections());
    }

    public function testAPauseThatIsTooLongWarns(): void
    {
        $this->setEnvironment('OTEL_PHP_AUTOLOAD_ENABLED', 'true');
        $this->setEnvironment('KBC_OTEL_EXPORT_BREAKER_PAUSE', '10000000000');
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);

        (new OtlpSpanExporterFactory())->create();

        self::assertSame(1, substr_count((string) json_encode($log->records), 'KBC_OTEL_EXPORT_BREAKER_PAUSE'));
    }

    public function testAnInvalidPauseWarnsAndKeepsThe30SecondDefault(): void
    {
        $server = new StalledServer();
        $this->setEnvironment('OTEL_EXPORTER_OTLP_ENDPOINT', $server->url());
        $this->setEnvironment('OTEL_PHP_AUTOLOAD_ENABLED', 'true');
        $this->setEnvironment('KBC_OTEL_EXPORT_BREAKER_PAUSE', 'soon');
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);
        $recorder = new SpanRecorder();
        $recorder->span('work')->startSpan()->end();
        $exporter = (new OtlpSpanExporterFactory())->create();

        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());
        usleep(300_000);
        self::assertFalse($exporter->export($recorder->finishedSpans())->await());

        self::assertSame(2, $server->countConnections());
        self::assertStringContainsString('KBC_OTEL_EXPORT_BREAKER_PAUSE', (string) json_encode($log->records));
    }
}

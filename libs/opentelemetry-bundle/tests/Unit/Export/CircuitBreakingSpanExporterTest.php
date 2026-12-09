<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Closure;
use Generator;
use Keboola\OpenTelemetryBundle\Export\CircuitBreakingSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class CircuitBreakingSpanExporterTest extends TestCase
{
    private const SECOND = 1_000_000_000;

    private int $now = 0;

    protected function setUp(): void
    {
        parent::setUp();
        $this->clearSharedPause();
    }

    protected function tearDown(): void
    {
        $this->clearSharedPause();
        parent::tearDown();
    }

    public function testExportsWhileTheExportsSucceed(): void
    {
        $inner = new ScriptedSpanExporter([true, true, true]);
        $exporter = $this->createBreaker($inner);

        self::assertTrue($exporter->export([])->await());
        self::assertTrue($exporter->export([])->await());
        self::assertTrue($exporter->export([])->await());
        self::assertSame(3, $inner->calls);
    }

    public function testSkipsExportsFor30SecondsAfterTwoFailures(): void
    {
        $inner = new ScriptedSpanExporter([false, false, false, true, true]);
        $exporter = $this->createBreaker($inner);

        self::assertFalse($exporter->export([])->await());
        self::assertFalse($exporter->export([])->await());
        self::assertSame(2, $inner->calls);

        $this->now = 29 * self::SECOND;
        self::assertFalse($exporter->export([])->await());
        self::assertFalse($exporter->export([])->await());
        self::assertSame(2, $inner->calls);

        // the probe after the pause fails: paused again, from the time of the probe
        $this->now = 30 * self::SECOND;
        self::assertFalse($exporter->export([])->await());
        self::assertSame(3, $inner->calls);
        $this->now = 59 * self::SECOND;
        self::assertFalse($exporter->export([])->await());
        self::assertSame(3, $inner->calls);

        $this->now = 60 * self::SECOND;
        self::assertTrue($exporter->export([])->await());
        self::assertTrue($exporter->export([])->await());
        self::assertSame(5, $inner->calls);
    }

    public function testASuccessBetweenTwoFailuresPreventsThePause(): void
    {
        $inner = new ScriptedSpanExporter([false, true, false, true]);
        $exporter = $this->createBreaker($inner);

        for ($i = 0; $i < 4; $i++) {
            $exporter->export([])->await();
        }

        self::assertSame(4, $inner->calls);
    }

    public function testAFailureOlderThanTwoPausesDoesNotCount(): void
    {
        $inner = new ScriptedSpanExporter([false, false, true]);
        $exporter = $this->createBreaker($inner);

        self::assertFalse($exporter->export([])->await());
        $this->now = 61 * self::SECOND;
        self::assertFalse($exporter->export([])->await());
        self::assertTrue($exporter->export([])->await());
        self::assertSame(3, $inner->calls);
    }

    public function testThePauseIsConfigurable(): void
    {
        $inner = new ScriptedSpanExporter([false, false, true]);
        $exporter = new CircuitBreakingSpanExporter(
            $inner,
            pauseSeconds: 2,
            nanoTime: Closure::fromCallable(fn (): int => $this->now),
        );

        self::assertFalse($exporter->export([])->await());
        self::assertFalse($exporter->export([])->await());
        $this->now = self::SECOND;
        self::assertFalse($exporter->export([])->await());
        self::assertSame(2, $inner->calls);

        $this->now = 2 * self::SECOND;
        self::assertTrue($exporter->export([])->await());
        self::assertSame(3, $inner->calls);
    }

    public static function exceptionProvider(): Generator
    {
        yield 'failed future' => [false];
        yield 'thrown' => [true];
    }

    #[DataProvider('exceptionProvider')]
    public function testAnExportEndingWithAnExceptionIsAFailure(bool $throw): void
    {
        $inner = new ScriptedSpanExporter([new RuntimeException('boom'), new RuntimeException('boom')]);
        $inner->throwInsteadOfFailing = $throw;
        $exporter = $this->createBreaker($inner);

        self::assertFalse($exporter->export([])->await());
        self::assertFalse($exporter->export([])->await());
        self::assertFalse($exporter->export([])->await());
        self::assertSame(2, $inner->calls);
    }

    public function testWithoutApcuAnExporterRemembersItsOwnPause(): void
    {
        $result = PhpProcess::run('breaker', iniSettings: ['apc.enable_cli=0'])->result();

        self::assertSame(['apcu' => false, 'calls' => 4, 'agedCalls' => 3], $result);
    }

    public function testShutdownAndForceFlushAreDelegated(): void
    {
        $inner = new ScriptedSpanExporter([]);
        $exporter = new CircuitBreakingSpanExporter($inner);

        self::assertTrue($exporter->forceFlush());
        self::assertTrue($exporter->shutdown());
        self::assertSame(['forceFlush', 'shutdown'], $inner->delegated);
    }

    /**
     * Where APCu is on, the pause one test leaves would be seen by the next one.
     */
    private function clearSharedPause(): void
    {
        if (function_exists('apcu_enabled') && apcu_enabled()) {
            apcu_clear_cache();
        }
    }

    private function createBreaker(ScriptedSpanExporter $inner): CircuitBreakingSpanExporter
    {
        return new CircuitBreakingSpanExporter($inner, nanoTime: Closure::fromCallable(fn (): int => $this->now));
    }
}

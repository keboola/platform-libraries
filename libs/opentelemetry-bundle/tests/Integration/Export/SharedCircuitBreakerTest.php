<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\Export;

use Closure;
use Keboola\OpenTelemetryBundle\Export\CircuitBreakingSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use PHPUnit\Framework\TestCase;

/**
 * mod_php and FrankenPHP build a new exporter for each request, so the pause lives in APCu.
 */
class SharedCircuitBreakerTest extends TestCase
{
    private const SECOND = 1_000_000_000;

    private int $now = 0;

    protected function setUp(): void
    {
        parent::setUp();
        self::assertTrue(apcu_enabled());
        apcu_clear_cache();
    }

    protected function tearDown(): void
    {
        apcu_clear_cache();
        parent::tearDown();
    }

    public function testThePauseIsSharedByExporterInstances(): void
    {
        $this->failInTwoExporters();

        $second = new ScriptedSpanExporter([true]);
        $this->now = 29 * self::SECOND;
        self::assertFalse($this->createBreaker($second)->export([])->await());
        self::assertSame(0, $second->calls);

        $this->now = 30 * self::SECOND;
        self::assertTrue($this->createBreaker($second)->export([])->await());
        self::assertSame(1, $second->calls);
    }

    public function testOnlyOneExporterProbesAfterTheSharedPause(): void
    {
        $this->failInTwoExporters();

        $this->now = 30 * self::SECOND;
        $concurrent = new ScriptedSpanExporter([true]);
        $concurrentResult = null;
        $probing = new ScriptedSpanExporter([true]);
        $probing->duringExport = function () use ($concurrent, &$concurrentResult): void {
            $concurrentResult = $this->createBreaker($concurrent)->export([])->await();
        };

        self::assertTrue($this->createBreaker($probing)->export([])->await());
        self::assertSame(1, $probing->calls);
        self::assertFalse($concurrentResult);
        self::assertSame(0, $concurrent->calls);

        self::assertTrue($this->createBreaker($concurrent)->export([])->await());
        self::assertSame(1, $concurrent->calls);
    }

    public function testAFailedProbePausesEverybodyAgain(): void
    {
        $this->failInTwoExporters();

        $this->now = 30 * self::SECOND;
        self::assertFalse($this->createBreaker(new ScriptedSpanExporter([false]))->export([])->await());

        $other = new ScriptedSpanExporter([true]);
        $this->now = 59 * self::SECOND;
        self::assertFalse($this->createBreaker($other)->export([])->await());
        self::assertSame(0, $other->calls);
    }

    public function testTheSharedPauseUsesThePauseOfTheExporter(): void
    {
        $this->failInTwoExporters(2);

        $this->now = self::SECOND;
        $early = new ScriptedSpanExporter([true]);
        self::assertFalse($this->createBreaker($early, 2)->export([])->await());
        self::assertSame(0, $early->calls);

        $this->now = 2 * self::SECOND;
        $probing = new ScriptedSpanExporter([false]);
        self::assertFalse($this->createBreaker($probing, 2)->export([])->await());
        self::assertSame(1, $probing->calls);

        // the failed probe paused again for 2 s, not for 30 s
        $this->now = 4 * self::SECOND;
        $after = new ScriptedSpanExporter([true]);
        self::assertTrue($this->createBreaker($after, 2)->export([])->await());
        self::assertSame(1, $after->calls);
    }

    public function testASuccessOfAnotherExporterPreventsThePause(): void
    {
        foreach ([false, true, false, true] as $result) {
            $inner = new ScriptedSpanExporter([$result]);
            self::assertSame($result, $this->createBreaker($inner)->export([])->await());
            self::assertSame(1, $inner->calls);
        }
    }

    private function failInTwoExporters(int $pauseSeconds = 30): void
    {
        for ($i = 0; $i < 2; $i++) {
            $inner = new ScriptedSpanExporter([false]);
            self::assertFalse($this->createBreaker($inner, $pauseSeconds)->export([])->await());
            self::assertSame(1, $inner->calls);
        }
    }

    private function createBreaker(ScriptedSpanExporter $inner, int $pauseSeconds = 30): CircuitBreakingSpanExporter
    {
        return new CircuitBreakingSpanExporter(
            $inner,
            pauseSeconds: $pauseSeconds,
            nanoTime: Closure::fromCallable(fn (): int => $this->now),
        );
    }
}

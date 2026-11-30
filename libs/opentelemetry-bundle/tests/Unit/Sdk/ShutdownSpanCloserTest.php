<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class ShutdownSpanCloserTest extends TestCase
{
    public static function fatalProvider(): Generator
    {
        yield 'uncaught exception' => ['exception'];
        yield 'memory limit' => ['memory'];
    }

    #[DataProvider('fatalProvider')]
    public function testMarksTheOpenSpansAsFailedOnAFatalError(string $end): void
    {
        [$collector, $process] = $this->endProcess($end);

        self::assertSame(255, $process->exitCode, $process->errorOutput);
        $statuses = array_column($collector->spans(), 'status', 'name');
        ksort($statuses);
        $failed = ['message' => 'PHP fatal error E_ERROR', 'code' => 'STATUS_CODE_ERROR'];
        self::assertEquals(
            [
                'child' => $failed,
                'ended in scope' => ['code' => 'STATUS_CODE_OK'],
                'finished' => [],
                'root' => $failed,
            ],
            $statuses,
        );
        self::assertStringNotContainsString('SECRET-CANARY', $collector->payload());
    }

    public static function normalEndProvider(): Generator
    {
        yield 'exit' => ['exit'];
        yield 'end of the script' => ['script'];
        yield 'after a warning' => ['warning'];
    }

    #[DataProvider('normalEndProvider')]
    public function testEndsTheOpenSpansWithoutAStatusOtherwise(string $end): void
    {
        [$collector, $process] = $this->endProcess($end);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $statuses = array_column($collector->spans(), 'status', 'name');
        ksort($statuses);
        self::assertSame(
            ['child' => [], 'ended in scope' => ['code' => 'STATUS_CODE_OK'], 'finished' => [], 'root' => []],
            $statuses,
        );
    }

    /**
     * @return array{Collector, PhpProcess}
     */
    private function endProcess(string $end): array
    {
        $collector = new Collector();
        $process = PhpProcess::run('shutdown', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_END' => $end,
        ]);

        return [$collector, $process];
    }
}

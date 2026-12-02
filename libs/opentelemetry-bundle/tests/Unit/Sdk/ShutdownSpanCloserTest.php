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
        // each span is exported once
        self::assertCount(4, $collector->spans());
    }

    public function testKeepsTheSpansOpenForTheShutdownFunctionsOfTheApplication(): void
    {
        [$collector, $process] = $this->endProcess('script', 'traces');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertCount(5, $collector->spans());
        // the scope that the script left on top is still the current one
        self::assertSame($spans['ended in scope']['spanId'], $spans['cleanup']['parentSpanId']);
        self::assertTrue($spans['cleanup']['attributes']['shutting_down']);
    }

    public function testRemembersTheFatalErrorWhenAShutdownFunctionRaisesAWarning(): void
    {
        [$collector, $process] = $this->endProcess('exception', 'warns');

        self::assertSame(255, $process->exitCode, $process->errorOutput);
        self::assertEquals(
            ['message' => 'PHP fatal error E_ERROR', 'code' => 'STATUS_CODE_ERROR'],
            array_column($collector->spans(), 'status', 'name')['root'],
        );
    }

    public function testDoesNotEndASpanThatAShutdownFunctionEnded(): void
    {
        [$collector, $process] = $this->endProcess('exception', 'ends the child');

        self::assertSame(255, $process->exitCode, $process->errorOutput);
        self::assertCount(5, $collector->spans());
        self::assertEquals(
            ['message' => 'cleanup failed', 'code' => 'STATUS_CODE_ERROR'],
            array_column($collector->spans(), 'status', 'name')['child'],
        );
    }

    public function testMarksTheOpenSpansAsFailedWhenAsked(): void
    {
        [$collector, $process] = $this->endProcess('failed');

        self::assertSame(143, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        $failed = ['message' => 'terminated by signal 15', 'code' => 'STATUS_CODE_ERROR'];
        self::assertEquals($failed, $spans['root']['status']);
        self::assertEquals($failed, $spans['child']['status']);
        self::assertSame(['code' => 'STATUS_CODE_OK'], $spans['ended in scope']['status']);
        self::assertSame([], $spans['finished']['status']);
        self::assertFalse($spans['root']['attributes']['shutting_down']);
    }

    public function testAFatalErrorWinsOverAnAskedFailure(): void
    {
        [$collector] = $this->endProcess('failed, then fatal');

        self::assertEquals(
            ['message' => 'PHP fatal error E_ERROR', 'code' => 'STATUS_CODE_ERROR'],
            array_column($collector->spans(), 'status', 'name')['root'],
        );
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
    private function endProcess(string $end, ?string $shutdown = null): array
    {
        $collector = new Collector();
        $process = PhpProcess::run('shutdown', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_END' => $end,
        ] + ($shutdown === null ? [] : ['TEST_SHUTDOWN' => $shutdown]));

        return [$collector, $process];
    }
}

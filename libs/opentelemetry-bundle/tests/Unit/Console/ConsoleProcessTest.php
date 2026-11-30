<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The spans that a console process exports, with the instrumentation of contrib on, as in a service.
 */
class ConsoleProcessTest extends TestCase
{
    private const SCOPE = 'keboola.opentelemetry_bundle.console';

    /**
     * Fails once contrib traces console commands itself: see record 0025 before changing it.
     */
    public function testExportsOneRootForACommandWithoutAnyOtherFlush(): void
    {
        [$collector, $process] = $this->runConsole('success');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(['app:report', 'finished step'], array_keys($spans));
        self::assertCount(2, $collector->spans());
        self::assertSame('SPAN_KIND_SERVER', $spans['app:report']['kind']);
        self::assertSame(self::SCOPE, $spans['app:report']['scope']);
        self::assertSame([], $spans['app:report']['status']);
    }

    public static function signalProvider(): Generator
    {
        yield 'SIGTERM ends the command' => ['sigterm', 'terminated by signal 15'];
        yield 'SIGTERM that the command handles' => ['sigterm handled', 'terminated by signal 15'];
        yield 'SIGTERM that a listener ignores' => ['sigterm ignored', 'terminated by signal 15'];
        yield 'SIGUSR1 ends the command' => ['sigusr1', 'terminated by signal 10'];
        yield 'SIGTERM ends a command that the command runs' => ['nested sigterm', 'terminated by signal 15'];
    }

    #[DataProvider('signalProvider')]
    public function testFailsTheRootOfACommandStoppedByASignal(string $scenario, string $description): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertEndedBySignal($process);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(['app:report', 'finished step', 'open step'], array_keys($spans));
        self::assertEquals(
            ['message' => $description, 'code' => 'STATUS_CODE_ERROR'],
            $spans['app:report']['status'],
        );
        // the end of the outer command is not seen when the process ends inside the inner one
        if (!str_contains($scenario, 'nested')) {
            self::assertSame(
                ['process.exit.code' => (string) $process->exitCode],
                $spans['app:report']['attributes'],
            );
        }
    }

    public function testDoesNotFailTheRootOnASignalThatStopsNothing(): void
    {
        [$collector, $process] = $this->runConsole('sigusr1 ignored');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame([], $spans['app:report']['status']);
    }

    public static function processSignalProvider(): Generator
    {
        yield 'SIGTERM ends the command' => ['process sigterm', 'terminated by signal 15'];
        yield 'SIGTERM that the command handles' => ['process sigterm handled', 'terminated by signal 15'];
        yield 'SIGUSR1 ends the command' => ['process sigusr1', 'terminated by signal 10'];
    }

    #[DataProvider('processSignalProvider')]
    public function testFailsTheProcessSpanOfACommandStoppedByASignal(string $scenario, string $description): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertEndedBySignal($process);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(['process', 'finished step', 'open step'], array_keys($spans));
        $failed = ['message' => $description, 'code' => 'STATUS_CODE_ERROR'];
        self::assertEquals($failed, $spans['process']['status']);
        self::assertSame((string) $process->exitCode, $spans['process']['attributes']['process.exit.code']);
        self::assertSame([], $spans['finished step']['status']);
    }

    public function testFailsTheSpansThatAreOpenWhenASignalEndsTheProcess(): void
    {
        [$collector] = $this->runConsole('process sigterm');

        $spans = array_column($collector->spans(), null, 'name');
        self::assertEquals(
            ['message' => 'terminated by signal 15', 'code' => 'STATUS_CODE_ERROR'],
            $spans['open step']['status'],
        );
    }

    public static function daemonSignalProvider(): Generator
    {
        yield 'SIGTERM ends the daemon' => ['process daemon sigterm'];
        yield 'SIGTERM that a listener ignores' => ['process daemon sigterm ignored'];
    }

    #[DataProvider('daemonSignalProvider')]
    public function testTakesASignalThatStopsADaemonAsItsNormalEnd(string $scenario): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertEndedBySignal($process);
        foreach ($collector->spans() as $span) {
            self::assertSame([], $span['status'], $span['name']);
        }
        self::assertContains('process', $collector->spanNames());
    }

    public function testAddsNoRootBesideTheConsoleSpanOfContrib(): void
    {
        [$collector, $process] = $this->runConsole('contrib');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(['app:report', 'finished step'], array_keys($spans));
        self::assertCount(2, $collector->spans());
        self::assertSame('SPAN_KIND_INTERNAL', $spans['app:report']['kind']);
        self::assertSame([], $spans['app:report']['attributes']);
    }

    public static function contribDaemonProvider(): Generator
    {
        yield 'alone' => ['contrib daemon', ['finished step', 'messenger:consume']];
        yield 'under a span of the process' => [
            'contrib daemon process',
            // the process span of this script is never ended by it, the package ends it at shutdown
            ['finished step', 'messenger:consume', 'process'],
        ];
    }

    /**
     * @param list<string> $expected
     */
    #[DataProvider('contribDaemonProvider')]
    public function testKeepsTheUnitsOfADaemonOutOfTheConsoleSpanOfContrib(string $scenario, array $expected): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing($expected, array_keys($spans));
        self::assertSame('', $spans['finished step']['parent']);
    }

    // Symfony 8 exits with 128 + the number of the signal, the versions before it with 0
    private static function assertEndedBySignal(PhpProcess $process): void
    {
        self::assertContains($process->exitCode, [0, 128 + 10, 128 + 15], $process->errorOutput);
        self::assertSame('', $process->errorOutput);
    }

    /**
     * @return array{Collector, PhpProcess}
     */
    private function runConsole(string $scenario): array
    {
        $collector = new Collector();
        $process = PhpProcess::run('console', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_SCENARIO' => $scenario,
        ]);

        return [$collector, $process];
    }
}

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

    public static function openSpanProvider(): Generator
    {
        yield 'under the root of the command' => ['sigterm', ['app:report', 'open step'], []];
        yield 'under a span of the process' => ['process sigterm', ['process', 'open step'], []];
        yield 'of a command without a root' => ['cache sigterm', ['open step'], []];
        // the end of contrib runs when the process ends and takes the top scope, here the one of the open step
        yield 'under the console span of contrib' => ['contrib sigterm', ['app:report'], ['open step']];
    }

    /**
     * @param list<string> $failed
     * @param list<string> $ended spans that something else ended first
     */
    #[DataProvider('openSpanProvider')]
    public function testFailsTheSpansThatAreOpenWhenASignalEndsTheProcess(
        string $scenario,
        array $failed,
        array $ended,
    ): void {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertEndedBySignal($process);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing([...$failed, ...$ended, 'finished step'], array_keys($spans));
        foreach ($failed as $name) {
            self::assertEquals(
                ['message' => 'terminated by signal 15', 'code' => 'STATUS_CODE_ERROR'],
                $spans[$name]['status'],
                $name,
            );
        }
        foreach ([...$ended, 'finished step'] as $name) {
            self::assertSame([], $spans[$name]['status'], $name);
        }
    }

    public static function debugSignalProvider(): Generator
    {
        yield 'in debug mode' => ['debug sigterm'];
        yield 'in debug mode, under a span of the process' => ['debug process sigterm'];
    }

    #[DataProvider('debugSignalProvider')]
    public function testKeepsTheRootWhenASignalEndsACommandWithAnOpenSpan(string $scenario): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertEndedBySignal($process);
        $root = str_contains($scenario, 'process') ? 'process' : 'app:report';
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing([$root, 'finished step', 'open step'], array_keys($spans));
        self::assertEquals(
            ['message' => 'terminated by signal 15', 'code' => 'STATUS_CODE_ERROR'],
            $spans[$root]['status'],
        );
    }

    public static function exitProvider(): Generator
    {
        yield 'plain' => ['exit'];
        yield 'in debug mode' => ['debug exit'];
    }

    #[DataProvider('exitProvider')]
    public function testKeepsTheExitCodeOfACommandThatEndsTheProcess(string $scenario): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertSame(4, $process->exitCode);
        self::assertEqualsCanonicalizing(['app:report', 'finished step', 'open step'], $collector->spanNames());
    }

    public function testKeepsTheRootOfACommandThatLeaksAScope(): void
    {
        [$collector, $process] = $this->runConsole('debug leak');

        self::assertSame(0, $process->exitCode);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(['app:report', 'finished step', 'leaked step'], array_keys($spans));
        self::assertSame('0', $spans['app:report']['attributes']['process.exit.code']);
    }

    public static function daemonSignalProvider(): Generator
    {
        yield 'SIGTERM ends a daemon on its own' => ['daemon sigterm'];
        yield 'SIGTERM ends the daemon' => ['process daemon sigterm'];
        yield 'SIGTERM that a listener ignores' => ['process daemon sigterm ignored'];
        yield 'SIGTERM ends a command that the daemon runs' => ['process daemon nested sigterm'];
    }

    #[DataProvider('daemonSignalProvider')]
    public function testTakesASignalThatStopsADaemonAsItsNormalEnd(string $scenario): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertEndedBySignal($process);
        foreach ($collector->spans() as $span) {
            self::assertSame([], $span['status'], $span['name']);
        }
        self::assertContains('open step', $collector->spanNames());
        self::assertSame(str_contains($scenario, 'process'), in_array('process', $collector->spanNames(), true));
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

    public function testAddsNoRootWhenContribTracesAnOverriddenDoRunAsWell(): void
    {
        [$collector, $process] = $this->runConsole('contrib framework');

        self::assertSame(0, $process->exitCode);
        // two spans of contrib, one in the other, and no root of the package
        self::assertEqualsCanonicalizing(['app:report', 'app:report', 'finished step'], $collector->spanNames());
        self::assertSame(
            ['SPAN_KIND_INTERNAL', 'SPAN_KIND_INTERNAL'],
            array_column(
                array_filter($collector->spans(), static fn(array $span) => $span['name'] === 'app:report'),
                'kind',
            ),
        );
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
        ], ['zend.assertions=1', 'display_errors=stderr']);
        // no notice of the context storage, which checks the order of the scopes while assertions are on
        self::assertSame('', $process->output . $process->errorOutput);

        return [$collector, $process];
    }
}

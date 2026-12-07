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

    /**
     * The resolver of the SDK reads the value "0" of php.ini as an empty one, and throws on it.
     */
    public function testRunsACommandWithoutARootWhenPhpIniTurnsTheSwitchOffWithZero(): void
    {
        [$collector, $process] = $this->runConsole('success', iniSettings: ['KBC_OTEL_TRACE_CLI=0']);

        self::assertSame(0, $process->exitCode, $process->output . $process->errorOutput);
        self::assertSame(['finished step'], $collector->spanNames());
    }

    public function testExportsTheSpansWhenPhpIniSetsTheSwitchOfThePdoSpansToZero(): void
    {
        [$collector, $process] = $this->runConsole('success', iniSettings: ['KBC_OTEL_PDO_DROP_HELPER_SPANS=0']);

        self::assertSame(0, $process->exitCode, $process->output . $process->errorOutput);
        self::assertEqualsCanonicalizing(['app:report', 'finished step'], $collector->spanNames());
    }

    // php.ini reads an unquoted off as an empty value
    public function testWarnsAboutAnEmptyValueOfPhpIni(): void
    {
        [$collector, $process] = $this->runConsole(
            'success',
            iniSettings: ['KBC_OTEL_TRACE_CLI=off'],
            isSilent: false,
        );

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertContains('app:report', $collector->spanNames());
        self::assertSame(1, substr_count($process->errorOutput, 'quote the value in php.ini'), $process->errorOutput);
    }

    public function testRunsACommandWithoutExtPcntl(): void
    {
        // the instrumentations of contrib warn that their extension is missing too
        $process = PhpProcess::run('console-without-pcntl', [], ['display_errors=stderr'], withoutPhpIni: true);

        self::assertSame(['pcntl' => false, 'exitCode' => 0], $process->result(), $process->errorOutput);
    }

    public static function signalProvider(): Generator
    {
        yield 'SIGTERM ends the command' => ['sigterm', 'terminated by signal 15'];
        yield 'SIGTERM whose handleSignal() returns 0' => ['sigterm handled returns0', 'terminated by signal 15'];
        yield 'SIGTERM whose handleSignal() returns 3' => ['sigterm handled returns3', 'terminated by signal 15'];
        yield 'SIGTERM whose exit code a listener sets' => ['sigterm setcode', 'terminated by signal 15'];
        yield 'SIGUSR1 ends the command' => ['sigusr1', 'terminated by signal 10'];
        yield 'SIGTERM ends a command that the command runs' => ['nested sigterm', 'terminated by signal 15'];
    }

    #[DataProvider('signalProvider')]
    public function testFailsTheRootOfACommandStoppedByASignal(string $scenario, string $description): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        // a code that the service picks wins over the default of Symfony
        str_contains($scenario, '3') || str_contains($scenario, 'setcode')
            ? self::assertSame(3, $process->exitCode, $process->errorOutput)
            : self::assertEndedBySignal($process);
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

    public static function survivedSignalProvider(): Generator
    {
        yield 'SIGTERM that the command handles' => ['sigterm handled'];
        yield 'SIGTERM that a listener ignores' => ['sigterm ignored'];
        yield 'in debug mode' => ['debug sigterm handled'];
        yield 'SIGTERM during a command that the command runs' => ['nested sigterm ignored'];
        yield 'SIGTERM during a traced call' => ['traced sigterm handled'];
        yield 'a handleSignal() that throws into a traced call' => ['traced sigterm handled throws'];
        yield 'under the console span of contrib' => ['contrib sigterm handled'];
        yield 'under a span of the process' => ['process sigterm handled'];
        yield 'under a span of the process, a listener' => ['process sigterm ignored'];
        yield 'with auto exit' => ['sigterm handled selfending'];
    }

    #[DataProvider('survivedSignalProvider')]
    public function testDoesNotFailACommandThatGoesOnAfterASignalAndSucceeds(string $scenario): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertContains('open step', $collector->spanNames());
        $exitCodes = [];
        foreach ($collector->spans() as $span) {
            self::assertSame([], $span['status'], $span['name']);
            $exitCodes[] = $span['attributes']['process.exit.code'] ?? null;
        }
        self::assertContains('0', $exitCodes);
        self::assertSame(str_contains($scenario, 'traced'), in_array('traced work', $collector->spanNames(), true));
    }

    public static function survivedSignalFailureProvider(): Generator
    {
        yield 'root of the command' => ['sigterm handled failing', 'app:report'];
        yield 'under a span of the process' => ['process sigterm ignored failing', 'process'];
        yield 'with auto exit' => ['sigterm handled failing selfending', 'app:report'];
    }

    #[DataProvider('survivedSignalFailureProvider')]
    public function testFailsWithTheExitCodeOfACommandThatGoesOnAfterASignal(string $scenario, string $root): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertSame(3, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEquals(['message' => 'Exit code 3', 'code' => 'STATUS_CODE_ERROR'], $spans[$root]['status']);
        self::assertSame([], $spans['open step']['status']);
    }

    public static function exitAfterSignalProvider(): Generator
    {
        yield 'handleSignal() ends the process' => ['sigterm handled dies', 'app:report'];
        yield 'under a span of the process' => ['process sigterm handled dies', 'process'];
        yield 'a traced call' => ['traced sigterm handled dies', 'app:report'];
        yield 'handleSignal() calls its parent first' => ['sigterm handled dies inherited', 'app:report'];
    }

    #[DataProvider('exitAfterSignalProvider')]
    public function testFailsACommandThatEndsTheProcessAfterASignal(string $scenario, string $root): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        $failed = ['message' => 'terminated by signal 15', 'code' => 'STATUS_CODE_ERROR'];
        self::assertEquals($failed, $spans[$root]['status']);
        self::assertEquals($failed, $spans['open step']['status']);
    }

    public function testDoesNotFailACommandThatGoesOnAfterASignalAndThenEndsTheProcess(): void
    {
        [$collector, $process] = $this->runConsole('sigterm handled walksoff');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertEqualsCanonicalizing(['app:report', 'finished step', 'open step'], $collector->spanNames());
        foreach ($collector->spans() as $span) {
            self::assertSame([], $span['status'], $span['name']);
        }
    }

    // a limit of record 0045
    public function testMarksNothingWhenAListenerEndsTheProcessInTheSignalEvent(): void
    {
        [$collector, $process] = $this->runConsole('sigterm quitting');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertContains('app:report', $collector->spanNames());
        foreach ($collector->spans() as $span) {
            self::assertSame([], $span['status'], $span['name']);
        }
    }

    public function testDoesNotBlameASurvivedSignalForTheExitOfAnotherOne(): void
    {
        [$collector, $process] = $this->runConsole('sigterm handled twosignals');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertContains('app:report', $collector->spanNames());
        foreach ($collector->spans() as $span) {
            self::assertSame([], $span['status'], $span['name']);
        }
    }

    public function testReportsTheFatalErrorOfACommandThatGoesOnAfterASignal(): void
    {
        [$collector, $process] = $this->runConsole('sigterm handled crashes', isSilent: false);

        self::assertSame(255, $process->exitCode);
        $spans = array_column($collector->spans(), null, 'name');
        foreach (['app:report', 'open step'] as $name) {
            self::assertSame('PHP fatal error E_ERROR', $spans[$name]['status']['message'] ?? null, $name);
        }
    }

    public function testLeavesASignalThatSymfonyDoesNotHandleToThePhpDefault(): void
    {
        [$collector, $process] = $this->runConsole('sigterm unsubscribed');

        self::assertNotSame(0, $process->exitCode);
        self::assertSame([], $collector->spans());
    }

    public static function processSignalProvider(): Generator
    {
        yield 'SIGTERM ends the command' => ['process sigterm', 'terminated by signal 15'];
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
        yield 'under the root of the command' => ['sigterm', ['app:report', 'open step']];
        yield 'under a span of the process' => ['process sigterm', ['process', 'open step']];
        // the end of contrib runs when the process ends and takes the top scope, here the one of the open step
        yield 'under the console span of contrib' => ['contrib sigterm', ['app:report', 'open step']];
    }

    /**
     * @param list<string> $failed
     */
    #[DataProvider('openSpanProvider')]
    public function testFailsTheSpansThatAreOpenWhenASignalEndsTheProcess(string $scenario, array $failed): void
    {
        [$collector, $process] = $this->runConsole($scenario);

        self::assertEndedBySignal($process);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing([...$failed, 'finished step'], array_keys($spans));
        foreach ($failed as $name) {
            self::assertEquals(
                ['message' => 'terminated by signal 15', 'code' => 'STATUS_CODE_ERROR'],
                $spans[$name]['status'],
                $name,
            );
        }
        self::assertSame([], $spans['finished step']['status']);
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

    public static function untracedSignalProvider(): Generator
    {
        $causes = ['switch off' => ['KBC_OTEL_TRACE_CLI' => 'off'], 'RoadRunner' => ['RR_MODE' => 'jobs']];
        foreach ($causes as $cause => $environment) {
            yield $cause . ', SIGTERM ends a command on its own' => ['daemon sigterm', $environment];
            yield $cause . ', SIGTERM ends the command' => ['process daemon sigterm', $environment];
            yield $cause . ', SIGTERM that a listener ignores' => ['process daemon sigterm ignored', $environment];
            yield $cause . ', SIGTERM ends a command that the command runs' => [
                'process daemon nested sigterm',
                $environment,
            ];
        }
        yield 'attribute, SIGTERM ends a command on its own' => ['marked sigterm', []];
        yield 'attribute, SIGTERM ends the command' => ['process marked sigterm', []];
        yield 'attribute, SIGTERM that a listener ignores' => ['process marked sigterm ignored', []];
        yield 'attribute, SIGTERM ends a command that the command runs' => ['process marked nested sigterm', []];
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('untracedSignalProvider')]
    public function testTakesASignalThatStopsACommandWithoutARootAsItsNormalEnd(
        string $scenario,
        array $environment,
    ): void {
        [$collector, $process] = $this->runConsole($scenario, $environment);

        self::assertEndedBySignal($process);
        foreach ($collector->spans() as $span) {
            self::assertSame([], $span['status'], $span['name']);
        }
        self::assertContains('open step', $collector->spanNames());
        self::assertNotContains('messenger:consume', $collector->spanNames());
        self::assertNotContains('app:daemon', $collector->spanNames());
        self::assertSame(str_contains($scenario, 'process'), in_array('process', $collector->spanNames(), true));
    }

    public function testMakesTheConsoleSpanOfContribAChildOfTheRootOfTheRun(): void
    {
        [$collector, $process] = $this->runConsole('contrib');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertEqualsCanonicalizing(['app:report', 'app:report', 'finished step'], $collector->spanNames());
        $spans = $collector->spans();
        $roots = array_values(array_filter($spans, static fn(array $span) => $span['parent'] === ''));
        self::assertCount(1, $roots);
        self::assertSame('SPAN_KIND_SERVER', $roots[0]['kind']);
        self::assertSame(self::SCOPE, $roots[0]['scope']);
        self::assertSame('0', $roots[0]['attributes']['process.exit.code']);
        $contrib = array_values(array_filter(
            $spans,
            static fn(array $span) => $span['parent'] === $roots[0]['spanId'],
        ));
        self::assertCount(1, $contrib);
        self::assertSame('SPAN_KIND_INTERNAL', $contrib[0]['kind']);
        self::assertSame([], $contrib[0]['attributes']);
    }

    public function testKeepsOneRootWhenContribTracesAnOverriddenDoRunAsWell(): void
    {
        [$collector, $process] = $this->runConsole('contrib framework');

        self::assertSame(0, $process->exitCode);
        // the root of the run, and two spans of contrib, one in the other
        self::assertEqualsCanonicalizing(
            ['app:report', 'app:report', 'app:report', 'finished step'],
            $collector->spanNames(),
        );
        $spans = $collector->spans();
        self::assertCount(1, array_filter($spans, static fn(array $span) => $span['parent'] === ''));
        self::assertSame(
            ['SPAN_KIND_INTERNAL', 'SPAN_KIND_INTERNAL', 'SPAN_KIND_SERVER'],
            array_column(array_filter($spans, static fn(array $span) => $span['name'] === 'app:report'), 'kind'),
        );
    }

    public static function contribDaemonProvider(): Generator
    {
        // no span of the run starts with the switch off and in a RoadRunner worker, so the span of contrib is the root
        $causes = ['switch off' => ['KBC_OTEL_TRACE_CLI' => 'off'], 'RoadRunner' => ['RR_MODE' => 'jobs']];
        foreach ($causes as $cause => $environment) {
            yield $cause . ', alone' => ['contrib daemon', ['finished step', 'messenger:consume'], $environment];
            yield $cause . ', under a span of the process' => [
                'contrib daemon process',
                // the process span of this script is never ended by it, the package ends it at shutdown
                ['finished step', 'messenger:consume', 'process'],
                $environment,
            ];
        }
        yield 'attribute, alone' => ['contrib marked', ['finished step'], []];
        yield 'attribute, under a span of the process' => [
            'contrib marked process',
            ['finished step', 'app:daemon', 'process'],
            [],
        ];
    }

    /**
     * @param list<string> $expected
     * @param array<string, string> $environment
     */
    #[DataProvider('contribDaemonProvider')]
    public function testKeepsTheUnitsOfADaemonOutOfTheConsoleSpanOfContrib(
        string $scenario,
        array $expected,
        array $environment,
    ): void {
        [$collector, $process] = $this->runConsole($scenario, $environment);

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
     * @param array<string, string> $environment
     * @param list<string> $iniSettings
     * @return array{Collector, PhpProcess}
     */
    private function runConsole(
        string $scenario,
        array $environment = [],
        array $iniSettings = [],
        bool $isSilent = true,
    ): array {
        $collector = new Collector();
        $process = PhpProcess::run('console', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_SCENARIO' => $scenario,
        ], ['zend.assertions=1', 'display_errors=stderr', ...$iniSettings]);
        // no notice of the context storage, which checks the order of the scopes while assertions are on
        if ($isSilent) {
            self::assertSame('', $process->output . $process->errorOutput);
        }

        return [$collector, $process];
    }
}

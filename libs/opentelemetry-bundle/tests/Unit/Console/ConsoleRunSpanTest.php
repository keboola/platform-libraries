<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The root span that starts at Application::run(), so that the work of an application around the one of Symfony
 * Console is part of the trace of the command (record 0044).
 */
class ConsoleRunSpanTest extends TestCase
{
    private const SCOPE = 'keboola.opentelemetry_bundle.console';
    private const CONTRIB_SCOPE = 'io.opentelemetry.contrib.php.symfony_console';

    public static function autoExitProvider(): Generator
    {
        yield 'run() returns' => [''];
        yield 'run() ends the process' => ['autoexit'];
    }

    #[DataProvider('autoExitProvider')]
    public function testMakesTheWorkAroundTheCommandPartOfItsTrace(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(
            ['app:report', 'lock acquire', 'command work', 'lock release'],
            array_keys($spans),
        );
        $root = $spans['app:report'];
        self::assertSame('SPAN_KIND_SERVER', $root['kind']);
        self::assertSame(self::SCOPE, $root['scope']);
        self::assertSame('', $root['parent']);
        self::assertSame([], $root['status']);
        self::assertSame('0', $root['attributes']['process.exit.code']);
        foreach (['lock acquire', 'command work', 'lock release'] as $name) {
            self::assertSame($root['spanId'], $spans[$name]['parent'], $name);
            self::assertSame($root['traceId'], $spans[$name]['traceId'], $name);
        }
    }

    #[DataProvider('autoExitProvider')]
    public function testFailsTheRootOfACommandThatReturnsAnExitCode(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario . ' failing');

        self::assertSame(3, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame('3', $spans['app:report']['attributes']['process.exit.code']);
        self::assertEquals(
            ['message' => 'Exit code 3', 'code' => 'STATUS_CODE_ERROR'],
            $spans['app:report']['status'],
        );
        self::assertSame($spans['app:report']['spanId'], $spans['lock release']['parent']);
    }

    public static function untracedProvider(): Generator
    {
        foreach (['' => 'run() returns', 'autoexit' => 'run() ends the process'] as $exit => $when) {
            yield 'attribute, ' . $when => ['untraced ' . $exit, []];
            yield 'switch off, ' . $when => ['' . $exit, ['KBC_OTEL_TRACE_CLI' => 'off']];
        }
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('untracedProvider')]
    public function testExportsNothingOfTheTraceOfACommandWithoutARoot(string $scenario, array $environment): void
    {
        [$collector, $process] = $this->runApp($scenario, $environment);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testKeepsTheUnitsOfAnUntracedCommandAsRootsOfTheirOwn(): void
    {
        [$collector, $process] = $this->runApp('untraced units');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(['unit 1', 'unit 2'], array_column($spans, 'name'));
        self::assertSame(['', ''], array_column($spans, 'parent'));
        self::assertNotSame($spans[0]['traceId'], $spans[1]['traceId']);
    }

    // a root client span is dropped whatever its status: no span is exported without its parent
    public function testDropsAFailedCallOfAnUntracedCommandThatIsARoot(): void
    {
        [$collector, $process] = $this->runApp('untraced failedcall');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testKeepsTheUnitsOfAnUntracedCommandThatASignalStops(): void
    {
        [$collector, $process] = $this->runApp('untraced units sigterm');

        self::assertContains($process->exitCode, [0, 128 + 15], $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(['unit 1', 'unit 2'], array_column($spans, 'name'));
        foreach ($spans as $span) {
            self::assertSame('', $span['parent']);
            self::assertSame([], $span['status'], $span['name']);
        }
    }

    public function testFailsTheRootOfACommandThatASignalStopsAndCutsOffTheWorkAfterIt(): void
    {
        [$collector, $process] = $this->runApp('sigterm');

        self::assertContains($process->exitCode, [0, 128 + 15], $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEquals(
            ['message' => 'terminated by signal 15', 'code' => 'STATUS_CODE_ERROR'],
            $spans['app:report']['status'],
        );
        self::assertSame($spans['app:report']['spanId'], $spans['lock acquire']['parent']);
        self::assertSame($spans['app:report']['spanId'], $spans['command work']['parent']);
    }

    public static function bareAppProvider(): Generator
    {
        yield 'a plain application' => ['notracer', 'app:report'];
        // the application gives such a command the name of the script
        yield 'a single command application' => ['single', 'console command'];
    }

    public static function untracedBareProvider(): Generator
    {
        $apps = ['a plain application' => 'notracer', 'a single command application' => 'single'];
        foreach ($apps as $name => $scenario) {
            yield $name . ', switch unset' => [$scenario, []];
            yield $name . ', switch off' => [$scenario, ['KBC_OTEL_TRACE_CLI' => 'off']];
        }
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('untracedBareProvider')]
    public function testTreatsABareApplicationAsAnUntracedCommand(string $scenario, array $environment): void
    {
        [$collector, $process] = $this->runApp($scenario . ' units', $environment);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        // the loose client spans are dropped as roots, the units are kept as roots of their own
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(['unit 1', 'unit 2'], array_column($spans, 'name'));
        self::assertSame(['', ''], array_column($spans, 'parent'));
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('untracedBareProvider')]
    public function testKeepsNoRunSpanForAFailedRunOfABareApplication(string $scenario, array $environment): void
    {
        [$collector, $process] = $this->runApp($scenario . ' failing', $environment);

        self::assertSame(3, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testDropsAFailedCallOfABareApplicationThatIsARoot(): void
    {
        [$collector, $process] = $this->runApp('notracer failedcall');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    #[DataProvider('bareAppProvider')]
    public function testTracesABareApplicationWhenTheSwitchIsOn(string $scenario, string $name): void
    {
        [$collector, $process] = $this->runApp($scenario . ' units', ['KBC_OTEL_TRACE_CLI' => 'on']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        $roots = array_values(array_filter($spans, static fn(array $span) => $span['parent'] === ''));
        self::assertCount(1, $roots);
        self::assertSame($name, $roots[0]['name']);
        self::assertSame('SPAN_KIND_SERVER', $roots[0]['kind']);
        self::assertSame(self::SCOPE, $roots[0]['scope']);
        self::assertSame([], $roots[0]['status']);
        self::assertSame('0', $roots[0]['attributes']['process.exit.code']);
        self::assertCount(1, array_unique(array_column($spans, 'traceId')));
        self::assertContains('command work', array_column($spans, 'name'));
        self::assertContains('unit 2', array_column($spans, 'name'));
        if ($scenario === 'notracer') {
            self::assertContains('lock acquire', array_column($spans, 'name'));
        }
    }

    public function testFailsTheRootOfABareApplicationThatReturnsAnExitCodeWhenTheSwitchIsOn(): void
    {
        [$collector, $process] = $this->runApp('notracer failing', ['KBC_OTEL_TRACE_CLI' => 'on']);

        self::assertSame(3, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame('3', $spans['app:report']['attributes']['process.exit.code']);
        self::assertEquals(
            ['message' => 'Exit code 3', 'code' => 'STATUS_CODE_ERROR'],
            $spans['app:report']['status'],
        );
        self::assertSame($spans['app:report']['spanId'], $spans['lock release']['parent']);
    }

    public function testRecordsTheExceptionOfABareApplicationWhenTheSwitchIsOn(): void
    {
        [$collector, $process] = $this->runApp('notracer throwing', ['KBC_OTEL_TRACE_CLI' => 'on']);

        self::assertSame(1, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEquals(
            ['message' => 'command failed', 'code' => 'STATUS_CODE_ERROR'],
            $spans['app:report']['status'],
        );
        self::assertSame(['exception'], $spans['app:report']['eventNames']);
    }

    public function testKeepsTheRootOfACommandThatRunsAnotherWithoutANewRun(): void
    {
        [$collector, $process] = $this->runApp('nestedfind');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['app:report', 'lock acquire', 'lock release', 'command work', 'inner work'],
            array_column($spans, 'name'),
        );
        self::assertSame(['app:report'], self::rootNames($spans));
    }

    public function testKeepsOneRootForABareApplicationWhoseCommandRunsAnotherWhenTheSwitchIsOn(): void
    {
        [$collector, $process] = $this->runApp('notracer nestedfind', ['KBC_OTEL_TRACE_CLI' => 'on']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['app:report', 'lock acquire', 'lock release', 'command work', 'inner work'],
            array_column($spans, 'name'),
        );
        self::assertSame(['app:report'], self::rootNames($spans));
    }

    public function testDropsTheRunOfABareApplicationWithoutACommandWhenItEndsWithoutAnError(): void
    {
        [$collector, $process] = $this->runApp('notracer version', ['KBC_OTEL_TRACE_CLI' => 'on']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testDropsAFailedRunWithoutACommandWhenTheSwitchIsOff(): void
    {
        [$collector, $process] = $this->runApp('unknown', ['KBC_OTEL_TRACE_CLI' => 'off']);

        self::assertSame(1, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testStartsNoSpanInAWorkerOfRoadRunner(): void
    {
        [$collector, $process] = $this->runApp('units', ['RR_MODE' => 'jobs']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        // the client spans of the lock and the command have no parent and are dropped; the units are kept
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(['unit 1', 'unit 2'], array_column($spans, 'name'));
        self::assertSame(['', ''], array_column($spans, 'parent'));
        self::assertNotContains(self::SCOPE, array_column($spans, 'scope'));
    }

    public static function noCommandProvider(): Generator
    {
        yield 'version' => ['version'];
        yield 'version, run() ends the process' => ['version autoexit'];
    }

    #[DataProvider('noCommandProvider')]
    public function testExportsNothingOfARunWithoutACommand(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public static function failedRunProvider(): Generator
    {
        yield 'unknown command' => ['unknown', 'Command "nope" is not defined'];
        yield 'unknown command, run() ends the process' => ['unknown autoexit', 'Command "nope" is not defined'];
        yield 'error before the command' => ['locked', 'lock is held'];
        yield 'error before the command, run() ends the process' => ['locked autoexit', 'lock is held'];
    }

    #[DataProvider('failedRunProvider')]
    public function testKeepsARunWithoutACommandThatFailed(string $scenario, string $message): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(1, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertArrayHasKey('console', $spans);
        self::assertArrayNotHasKey('command work', $spans);
        self::assertSame('SPAN_KIND_SERVER', $spans['console']['kind']);
        self::assertSame(self::SCOPE, $spans['console']['scope']);
        self::assertSame('STATUS_CODE_ERROR', $spans['console']['status']['code'] ?? null);
        self::assertStringContainsString($message, $spans['console']['status']['message'] ?? '');
        self::assertSame('1', $spans['console']['attributes']['process.exit.code'] ?? null);
        self::assertSame($spans['console']['spanId'], $spans['lock acquire']['parent']);
    }

    public function testStartsNoSecondRootForACommandThatRunsAnother(): void
    {
        [$collector, $process] = $this->runApp('nested');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            [
                'app:report',
                'lock acquire',
                'lock acquire',
                'command work',
                'inner work',
                'lock release',
                'lock release',
            ],
            array_column($spans, 'name'),
        );
        self::assertSame(['app:report'], self::rootNames($spans));
        self::assertCount(1, array_unique(array_column($spans, 'traceId')));
    }

    public function testNestsTheConsoleSpanOfContribInTheRootOfTheRun(): void
    {
        [$collector, $process] = $this->runApp('contrib');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $byScope = [];
        foreach ($collector->spans() as $span) {
            $byScope[$span['scope']][$span['name']] = $span;
        }
        $root = $byScope[self::SCOPE]['app:report'];
        $contrib = $byScope[self::CONTRIB_SCOPE]['app:report'];
        self::assertSame('', $root['parent']);
        self::assertSame('SPAN_KIND_SERVER', $root['kind']);
        self::assertSame('0', $root['attributes']['process.exit.code']);
        self::assertSame($root['spanId'], $contrib['parent']);
        // contrib hooks the doRun() of the application as well, so the work around the command is inside its span
        self::assertSame($contrib['spanId'], $byScope['test.db']['lock acquire']['parent']);
        self::assertSame($contrib['spanId'], $byScope['test.db']['lock release']['parent']);
        self::assertCount(1, array_unique(array_column($collector->spans(), 'traceId')));
        self::assertSame(['app:report'], self::rootNames($collector->spans()));
    }

    public function testDropsTheConsoleSpanOfContribOfAnUntracedCommandWithTheTrace(): void
    {
        [$collector, $process] = $this->runApp('contrib untraced units');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(['unit 1', 'unit 2'], array_column($spans, 'name'));
        self::assertSame(['', ''], array_column($spans, 'parent'));
    }

    public static function serverUnitProvider(): Generator
    {
        yield 'an untraced command' => ['untraced serverunit'];
        yield 'a plain application' => ['notracer serverunit'];
        yield 'a single command application' => ['single serverunit'];
    }

    #[DataProvider('serverUnitProvider')]
    public function testKeepsTheServerUnitsOfAnUntracedCommandAsRootsOfTheirOwn(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(
            ['job 1', 'job 1 step', 'job 1 query', 'job 2', 'job 2 step', 'job 2 query'],
            array_keys($spans),
        );
        foreach (['job 1', 'job 2'] as $job) {
            self::assertSame('SPAN_KIND_SERVER', $spans[$job]['kind'], $job);
            self::assertSame('', $spans[$job]['parent'], $job);
            foreach ([' step', ' query'] as $child) {
                self::assertSame($spans[$job]['spanId'], $spans[$job . $child]['parent'], $job . $child);
                self::assertSame($spans[$job]['traceId'], $spans[$job . $child]['traceId'], $job . $child);
            }
        }
        self::assertNotSame($spans['job 1']['traceId'], $spans['job 2']['traceId']);
    }

    public function testGivesATracedCommandThatAnUntracedOneRunsItsOwnRoot(): void
    {
        [$collector, $process] = $this->runApp('untraced nested');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['app:inner', 'lock acquire', 'inner work', 'lock release'],
            array_column($spans, 'name'),
        );
        self::assertSame(['app:inner'], self::rootNames($spans));
        self::assertCount(1, array_unique(array_column($spans, 'traceId')));
    }

    public function testGivesTheCommandAfterAFailedTerminateListenerItsOwnRoot(): void
    {
        [$collector, $process] = $this->runApp('staleterminate');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(['app:report', 'app:second'], self::rootNames($spans));
        $roots = array_column(array_filter($spans, static fn(array $span) => $span['parent'] === ''), null, 'name');
        $second = array_values(array_filter($spans, static fn(array $span) => $span['name'] === 'second work'));
        self::assertCount(1, $second);
        self::assertSame($roots['app:second']['spanId'], $second[0]['parent']);
    }

    #[DataProvider('autoExitProvider')]
    public function testFailsTheRootWhenTheApplicationFailsAfterTheCommand(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario . ' releasefails');

        self::assertSame(1, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEquals(
            ['message' => 'lock release failed', 'code' => 'STATUS_CODE_ERROR'],
            $spans['app:report']['status'],
        );
        self::assertSame(['exception'], $spans['app:report']['eventNames']);
        self::assertSame($spans['app:report']['spanId'], $spans['lock release']['parent']);
        self::assertSame('1', $spans['app:report']['attributes']['process.exit.code']);
    }

    #[DataProvider('autoExitProvider')]
    public function testRecordsTheExceptionOfACommandOnTheRootOnce(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario . ' throwing');

        self::assertSame(1, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEquals(
            ['message' => 'command failed', 'code' => 'STATUS_CODE_ERROR'],
            $spans['app:report']['status'],
        );
        self::assertSame(['exception'], $spans['app:report']['eventNames']);
    }

    public static function uncaughtProvider(): Generator
    {
        yield 'the application fails after the command' => ['uncaught releasefails', 'lock release failed'];
        yield 'the command fails' => ['uncaught throwing', 'command failed'];
    }

    #[DataProvider('uncaughtProvider')]
    public function testFailsTheRootWhenTheExceptionLeavesRun(string $scenario, string $message): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(1, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEquals(['message' => $message, 'code' => 'STATUS_CODE_ERROR'], $spans['app:report']['status']);
        self::assertSame(['exception'], $spans['app:report']['eventNames']);
    }

    public function testMakesACommandThatAKernelApplicationRunsFirstPartOfTheRealCommand(): void
    {
        [$collector, $process] = $this->runApp('kernelapp precommand');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['app:report', 'lock acquire', 'check work', 'command work', 'lock release'],
            array_column($spans, 'name'),
        );
        self::assertSame(['app:report'], self::rootNames($spans));
        self::assertCount(1, array_unique(array_column($spans, 'traceId')));
        $byName = array_column($spans, null, 'name');
        self::assertSame($byName['app:report']['spanId'], $byName['check work']['parent']);
        self::assertSame('0', $byName['app:report']['attributes']['process.exit.code']);
    }

    public function testDropsTheCommandThatAKernelApplicationRunsFirstWithAnUntracedCommand(): void
    {
        [$collector, $process] = $this->runApp('kernelapp precommand untraced');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testTracesAKernelApplicationWithoutAFirstCommand(): void
    {
        [$collector, $process] = $this->runApp('kernelapp');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame(['app:report'], self::rootNames($collector->spans()));
    }

    public static function clientCallProvider(): Generator
    {
        yield 'a traced command' => ['clientprobe', [], true];
        yield 'a traced command of a kernel application' => ['kernelapp clientprobe', [], true];
        yield 'an untraced command' => ['untraced clientprobe', [], false];
        yield 'a bare application' => ['notracer clientprobe', [], false];
        yield 'a bare application, switch on' => ['notracer clientprobe', ['KBC_OTEL_TRACE_CLI' => 'on'], true];
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('clientCallProvider')]
    public function testStartsAClientCallOnlyUnderASpan(string $scenario, array $environment, bool $isStarted): void
    {
        $collector = new Collector();
        $process = PhpProcess::run('console-run', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_SCENARIO' => $scenario,
        ], ['zend.assertions=1', 'display_errors=stderr']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame('', $process->errorOutput);
        self::assertSame(['client' => $isStarted], json_decode($process->output, true));
    }

    public static function droppedRunLogProvider(): Generator
    {
        yield 'an untraced command' => ['untraced logprobe'];
        yield 'a bare application' => ['notracer logprobe'];
    }

    #[DataProvider('droppedRunLogProvider')]
    public function testWritesNoIdsOfTheDroppedTraceOnceTheRunIsKnownToBeDropped(string $scenario): void
    {
        $logged = $this->logsOfApp($scenario);

        // nothing says yet that the run will be dropped
        self::assertArrayHasKey('trace_id', $logged['before']);
        self::assertSame([], $logged['command']);
        self::assertArrayHasKey('trace_id', $logged['job']);
        self::assertNotSame($logged['before']['trace_id'], $logged['job']['trace_id']);
        self::assertSame([], $logged['after']);
    }

    public function testWritesTheIdsOfTheRootOfATracedCommandAroundAndInsideIt(): void
    {
        $logged = $this->logsOfApp('logprobe');

        self::assertArrayHasKey('trace_id', $logged['before']);
        foreach (['command', 'job', 'after'] as $point) {
            self::assertSame($logged['before'], $logged[$point], $point);
        }
    }

    public static function helperProvider(): Generator
    {
        yield 'a plain application' => ['precommand'];
        yield 'a plain application, helper not added' => ['precommand detached'];
        yield 'a kernel application' => ['kernelapp precommand'];
        yield 'a kernel application, helper not added' => ['kernelapp precommand detached'];
        yield 'a plain application, helper in doRunCommand()' => ['override'];
        yield 'a kernel application, helper in doRunCommand()' => ['kernelapp override'];
        yield 'a plain application, helper in a listener before the tracer' => ['cmdlistener'];
        yield 'a plain application, helper of another application' => ['viaapp'];
        yield 'a kernel application, helper of another application' => ['kernelapp viaapp'];
    }

    #[DataProvider('helperProvider')]
    public function testMakesAHelperCommandThatTheApplicationRunsFirstPartOfTheRealCommand(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['app:report', 'lock acquire', 'check work', 'command work', 'lock release'],
            array_column($spans, 'name'),
        );
        self::assertSame(['app:report'], self::rootNames($spans));
        self::assertCount(1, array_unique(array_column($spans, 'traceId')));
        $byName = array_column($spans, null, 'name');
        self::assertSame($byName['app:report']['spanId'], $byName['check work']['parent']);
    }

    #[DataProvider('helperProvider')]
    public function testDropsAHelperCommandWithAnUntracedRealCommand(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario . ' untraced');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public static function bareHelperProvider(): Generator
    {
        yield 'a helper that is added' => ['notracer precommand serverunit'];
        yield 'a helper that is not added' => ['notracer precommand detached serverunit'];
        yield 'a helper in doRunCommand()' => ['notracer override serverunit'];
        yield 'a helper of another application' => ['notracer viaapp serverunit'];
    }

    #[DataProvider('bareHelperProvider')]
    public function testKeepsTheServerUnitsOfABareApplicationThatRunsAHelperFirst(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['job 1', 'job 1 step', 'job 1 query', 'job 2', 'job 2 step', 'job 2 query'],
            array_column($spans, 'name'),
        );
        self::assertSame(['job 1', 'job 2'], self::rootNames($spans));
    }

    public static function bareSwitchOnProvider(): Generator
    {
        yield 'a helper that is added' => ['notracer precommand'];
        yield 'a helper in doRunCommand()' => ['notracer override'];
        yield 'a helper of another application' => ['notracer viaapp'];
    }

    #[DataProvider('bareSwitchOnProvider')]
    public function testNamesTheRootOfABareApplicationAfterTheRealCommandWhenTheSwitchIsOn(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario, ['KBC_OTEL_TRACE_CLI' => 'on']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['app:report', 'lock acquire', 'check work', 'command work', 'lock release'],
            array_column($spans, 'name'),
        );
        self::assertSame(['app:report'], self::rootNames($spans));
    }

    public static function failedListenerProvider(): Generator
    {
        foreach (['' => 'run() returns', ' autoexit' => 'run() ends the process'] as $exit => $when) {
            yield 'a listener of the error event throws, ' . $when => [
                'errorthrows throwing' . $exit,
                'error listener failed',
                ['exception', 'exception'],
            ];
            yield 'a listener disables the command, ' . $when => [
                'disabled releasefails' . $exit,
                'lock release failed',
                ['exception'],
            ];
            yield 'a listener of the end above the tracer throws, ' . $when => [
                'termhigh' . $exit,
                'terminate listener failed',
                ['exception'],
            ];
        }
    }

    /**
     * @param list<string> $events
     */
    #[DataProvider('failedListenerProvider')]
    public function testFailsTheRootWhenAListenerFailsBeforeTheTracerEndsTheCommand(
        string $scenario,
        string $message,
        array $events,
    ): void {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(1, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEquals(['message' => $message, 'code' => 'STATUS_CODE_ERROR'], $spans['app:report']['status']);
        self::assertSame($events, $spans['app:report']['eventNames']);
        self::assertSame('1', $spans['app:report']['attributes']['process.exit.code']);
    }

    public static function untracedAfterWorkProvider(): Generator
    {
        yield 'a plain application' => ['untraced afterwork'];
        yield 'a kernel application' => ['kernelapp untraced afterwork'];
    }

    #[DataProvider('untracedAfterWorkProvider')]
    public function testDropsWorkThatTheApplicationDoesAfterAnUntracedCommand(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testKeepsTheTraceOfAnUntracedRunDroppedWhileItsRunsAreMoreThanTheRegistryHolds(): void
    {
        [$collector, $process] = $this->runApp('untraced evict');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        // the call before the command event of a run is exported when the batch of the processor fills right then
        self::assertSame([], array_values(array_diff($collector->spanNames(), ['lock acquire'])));
    }

    public static function exceptionCodeProvider(): Generator
    {
        yield 'a code of the exception' => ['releasefails autoexit code3', 3, '3'];
        yield 'a code above what a process gives' => ['releasefails autoexit code300', 255, '255'];
        yield 'a code above what a process gives, kernel' => ['kernelapp releasefails autoexit code300', 255, '255'];
    }

    #[DataProvider('exceptionCodeProvider')]
    public function testGivesTheRootTheExitCodeThatTheProcessEndsWith(
        string $scenario,
        int $processCode,
        string $rootCode,
    ): void {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame($processCode, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame($rootCode, $spans['app:report']['attributes']['process.exit.code']);
    }

    public static function rendersItselfProvider(): Generator
    {
        yield 'a plain application' => ['rendersitself', []];
        yield 'a kernel application' => ['kernelapp rendersitself', []];
        yield 'a command that runs a helper first' => ['helperin rendersitself', []];
        yield 'a bare application, switch on' => ['notracer rendersitself', ['KBC_OTEL_TRACE_CLI' => 'on']];
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('rendersItselfProvider')]
    public function testKeepsTheRootOfACommandThatPrintsAnErrorItHandled(string $scenario, array $environment): void
    {
        [$collector, $process] = $this->runApp($scenario, $environment);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame([], $spans['app:report']['status']);
        self::assertSame([], $spans['app:report']['eventNames']);
        self::assertSame('0', $spans['app:report']['attributes']['process.exit.code']);
    }

    public static function lateCodeProvider(): Generator
    {
        yield 'a plain application' => ['latecode'];
        yield 'a kernel application' => ['kernelapp latecode'];
    }

    #[DataProvider('lateCodeProvider')]
    public function testFailsTheRootWhenTheApplicationReturnsACodeAfterTheCommand(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(2, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame('2', $spans['app:report']['attributes']['process.exit.code']);
        self::assertEquals(
            ['message' => 'Exit code 2', 'code' => 'STATUS_CODE_ERROR'],
            $spans['app:report']['status'],
        );
    }

    public static function failedReleaseProvider(): Generator
    {
        foreach (['' => 'a plain application', 'kernelapp' => 'a kernel application'] as $application => $name) {
            yield $name => [trim($application . ' releasefails')];
            yield $name . ', run() ends the process' => [trim($application . ' releasefails autoexit')];
        }
    }

    #[DataProvider('failedReleaseProvider')]
    public function testGivesTheRootTheExitCodeOfAFailedReleaseOfTheLock(string $scenario): void
    {
        [$collector, $process] = $this->runApp($scenario);

        self::assertSame(1, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame('1', $spans['app:report']['attributes']['process.exit.code']);
        self::assertSame('STATUS_CODE_ERROR', $spans['app:report']['status']['code'] ?? null);
    }

    public function testEndsTheRootWhenRunEnds(): void
    {
        [$collector, $process] = $this->runApp('');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        // the root ends after the work of the application that follows the command
        self::assertGreaterThanOrEqual($spans['lock release']['endTime'], $spans['app:report']['endTime']);
    }

    /**
     * @param list<array{name: string, parent: string}> $spans
     * @return list<string>
     */
    private static function rootNames(array $spans): array
    {
        return array_column(array_filter($spans, static fn(array $span) => $span['parent'] === ''), 'name');
    }

    /**
     * @return array<string, array<string, string>>
     */
    private function logsOfApp(string $scenario): array
    {
        $collector = new Collector();
        $process = PhpProcess::run('console-run', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_SCENARIO' => $scenario,
        ], ['zend.assertions=1', 'display_errors=stderr']);
        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame('', $process->errorOutput);

        /** @var array<string, array<string, string>> */
        return $process->result();
    }

    /**
     * @param array<string, string> $environment
     * @return array{Collector, PhpProcess}
     */
    private function runApp(string $scenario, array $environment = []): array
    {
        $collector = new Collector();
        $process = PhpProcess::run('console-run', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_SCENARIO' => $scenario,
        ], ['zend.assertions=1', 'display_errors=stderr']);
        self::assertSame('', $process->output . $process->errorOutput);

        return [$collector, $process];
    }
}

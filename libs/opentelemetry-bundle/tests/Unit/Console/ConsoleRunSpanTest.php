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

    public function testKeepsAFailedCallOfAnUntracedCommandAsARootOfItsOwn(): void
    {
        [$collector, $process] = $this->runApp('untraced failedcall');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertSame(['failed call'], array_column($spans, 'name'));
        self::assertSame('', $spans[0]['parent']);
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

    // a limit of record 0044: nothing takes over the span of the run
    public function testDropsTheTraceOfASuccessfulRunOfAnApplicationWithoutTheConsoleTracer(): void
    {
        [$collector, $process] = $this->runApp('notracer units');

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testKeepsTheTraceOfAFailedRunOfAnApplicationWithoutTheConsoleTracerUnderTheRunSpan(): void
    {
        [$collector, $process] = $this->runApp('notracer failing');

        self::assertSame(3, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame(['console'], self::rootNames($collector->spans()));
        self::assertSame($spans['console']['spanId'], $spans['command work']['parent']);
    }

    public function testStartsNoSpanInAWorkerOfRoadRunner(): void
    {
        [$collector, $process] = $this->runApp('', ['RR_MODE' => 'jobs']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['lock acquire', 'command work', 'lock release'],
            array_column($spans, 'name'),
        );
        self::assertSame(['', '', ''], array_column($spans, 'parent'));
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

    /**
     * @param list<array{name: string, parent: string}> $spans
     * @return list<string>
     */
    private static function rootNames(array $spans): array
    {
        return array_column(array_filter($spans, static fn(array $span) => $span['parent'] === ''), 'name');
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

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Tracing only observes: a signal does to a process what it does without the package.
 */
class ConsoleSignalBehaviourTest extends TestCase
{
    public static function signalProvider(): Generator
    {
        yield 'Symfony ends the command' => ['plain', false];
        yield 'nothing dispatched' => ['nothing dispatched', false];
        yield 'a registry handler, another signal dispatched' => ['registry handler, other signal dispatched', false];
        yield 'a registry handler, nothing dispatched' => ['registry handler, nothing dispatched', false];
        yield 'handleSignal() returns a code' => ['handleSignal', false];
        yield 'handleSignal() ends the process' => ['handleSignal exits', false];
        yield 'a listener sets the code' => ['listener', false];
        yield 'during a command that the command runs' => ['nested', false];
        yield 'during a nested command, another signal dispatched' => ['nested, other signal dispatched', false];
        yield 'handleSignal() returns false' => ['handleSignal returns false', true];
    }

    #[DataProvider('signalProvider')]
    public function testDoesNotChangeWhatASignalDoes(string $scenario, bool $goesOn): void
    {
        // Symfony 6.4.32 and 7.4.7 crash in some scenarios, and the arguments in the trace hold the process ID
        $iniSettings = ['zend.exception_ignore_args=1'];
        $without = PhpProcess::run('console-signal', [
            'TEST_SCENARIO' => $scenario,
            'TEST_TRACER' => 'off',
            'OTEL_SDK_DISABLED' => 'true',
        ], $iniSettings);
        $collector = new Collector();
        $with = PhpProcess::run('console-signal', [
            'TEST_SCENARIO' => $scenario,
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
        ], $iniSettings);

        self::assertSame(
            [$without->exitCode, $without->output],
            [$with->exitCode, $with->output],
            $with->errorOutput,
        );
        self::assertSame($goesOn, str_contains($with->output, 'went on'), $with->output . $with->errorOutput);
    }
}

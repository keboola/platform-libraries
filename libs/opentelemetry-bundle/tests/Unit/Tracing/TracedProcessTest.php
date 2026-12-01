<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The spans of traced work that a process exports, however the process ends.
 */
class TracedProcessTest extends TestCase
{
    public static function endProvider(): Generator
    {
        $outcomes = [
            'sigterm' => 'terminated by signal 15',
            'fatal' => 'PHP fatal error E_ERROR',
            'compile error' => 'PHP fatal error E_COMPILE_ERROR',
            'uncaught' => 'the work failed',
            'exit' => null,
        ];
        foreach (['attribute' => 'attribute work', 'traceMethod' => 'traced work'] as $with => $name) {
            foreach ($outcomes as $outcome => $failure) {
                yield $with . ', ' . $outcome => [$with, $name, $outcome, $failure];
            }
        }
    }

    #[DataProvider('endProvider')]
    public function testExportsTheSpanOfWorkThatEndsTheProcess(
        string $with,
        string $name,
        string $outcome,
        ?string $failure,
    ): void {
        [$collector, $process] = $this->runScript(['TEST_WITH' => $with, 'TEST_OUTCOME' => $outcome]);

        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(['my-script', $name], array_keys($spans), $process->errorOutput);
        self::assertSame($spans['my-script']['spanId'], $spans[$name]['parentSpanId']);
        self::assertEquals(
            $failure === null ? [] : ['message' => $failure, 'code' => 'STATUS_CODE_ERROR'],
            $spans[$name]['status'],
        );
    }

    public static function apiProvider(): Generator
    {
        yield 'attribute' => ['attribute', 'attribute work'];
        yield 'traceMethod' => ['traceMethod', 'traced work'];
    }

    #[DataProvider('apiProvider')]
    public function testReportsNothingWithAssertionsOnWhenTheWorkLeaksAScope(string $with, string $name): void
    {
        [$collector, $process] = $this->runScript(
            ['TEST_WITH' => $with, 'TEST_OUTCOME' => 'leak and throw'],
            ['zend.assertions=1'],
        );

        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(['my-script', $name, 'leaked'], array_keys($spans), $process->errorOutput);
        self::assertSame('the work failed', $spans[$name]['status']['message'] ?? null);
        self::assertSame($spans[$name]['spanId'], $spans['leaked']['parentSpanId']);
        self::assertStringContainsString('{"assertions":"1","notices":[]}', $process->output);
    }

    public function testRedactsTheValuesOfTheAttributes(): void
    {
        [$collector, $process] = $this->runScript(['TEST_OUTCOME' => 'secrets']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), 'attributes', 'name');
        $attributes = $spans['Keboola\OpenTelemetryBundle\Tests\Support\Traced\Command::secrets'];
        self::assertSame('https://host.test', $attributes['my-app.callback']);
        self::assertSame('https://host.test', $attributes['my-app.url']);
        self::assertSame('[redacted]', $attributes['my-app.token']);
        self::assertSame(['values' => [['stringValue' => '[redacted]']]], $attributes['my-app.list']);
        self::assertStringNotContainsString('SECRET-CANARY', $collector->payload());
        self::assertStringNotContainsString('SECRETCANARY', $collector->payload());
    }

    /**
     * @param array<string, string> $environment
     * @param list<string> $iniSettings
     * @return array{Collector, PhpProcess}
     */
    private function runScript(array $environment, array $iniSettings = []): array
    {
        $collector = new Collector();
        $process = PhpProcess::run('traced', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
        ], $iniSettings);

        return [$collector, $process];
    }
}

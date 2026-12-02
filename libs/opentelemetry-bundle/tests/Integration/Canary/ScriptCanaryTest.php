<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\Canary;

use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryRunTestCase;

/**
 * A command line script with a process span, which an uncaught exception ends.
 */
class ScriptCanaryTest extends CanaryRunTestCase
{
    public function testNoSecretOfAScriptIsExported(): void
    {
        $this->plant(
            'argument',
            'process.userinfo',
            'process.path',
            'process.plain',
        );
        $this->plantTokens('process');

        $traceState = $this->traceState();

        $run = $this->runPhp(
            [
                dirname(__DIR__, 2) . '/Support/app/canary-script.php',
                '--password=' . $this->planted('argument'),
            ],
            $this->scenarioEnvironment() + [
                // as whoever starts the process sets them
                'TRACEPARENT' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
                'TRACESTATE' => $traceState,
            ],
        );

        self::assertSame(255, $run->exitCode, $run->errorOutput);
        $this->assertOnlyKnownLeaks([
            'process.plain' => 'record 0027: plain secrets in span names',
            'tracestate' => 'record 0027: a plain value in the trace state',
        ]);
        $name = sprintf(
            'import https://files.example.com %s %s',
            self::REDACTED_TOKENS,
            $this->planted('process.plain'),
        );
        $this->assertScenarioWasRecorded($name);
        self::assertSame($this->exportedTraceState(), array_column($this->spans(), null, 'name')[$name]['traceState']);
        // the package changes the exported copy only
        $outgoing = json_decode((string) strtok($run->output, "\n"), true);
        self::assertIsArray($outgoing, $run->output);
        self::assertSame($traceState, $outgoing['tracestate'] ?? null);
        $this->assertLogRecordHasTheIdsOfItsSpan($run->errorOutput);
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Process;

use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\TestCase;

class SignalExitWithoutPcntlTest extends TestCase
{
    public function testWarnsAndLetsTheScriptRunWithoutExtPcntl(): void
    {
        $collector = new Collector();
        $process = PhpProcess::run(
            'signal',
            [
                'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
                'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
                'TEST_WORK' => 'nothing',
            ],
            // a disabled function does not exist, as without the extension
            ['disable_functions=pcntl_signal,pcntl_async_signals', 'log_errors=1', 'error_log=/dev/stderr'],
        );

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame("installed: false\nready\ndone\n", $process->output);
        self::assertSame(1, substr_count($process->errorOutput, 'ext-pcntl is not available'));
        self::assertCount(3, $collector->spans());
    }
}

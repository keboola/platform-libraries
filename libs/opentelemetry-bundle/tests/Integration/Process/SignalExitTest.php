<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\Process;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\SignalledProcess;
use Keboola\OpenTelemetryBundle\Tests\Support\StalledServer;
use Keboola\OpenTelemetryBundle\Tests\Support\WebServer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class SignalExitTest extends TestCase
{
    // numbers, because the constants of ext-pcntl are what the tested code must cope without
    private const SIGINT = 2;
    private const SIGTERM = 15;

    public static function signalProvider(): Generator
    {
        foreach (['SIGTERM' => self::SIGTERM, 'SIGINT' => self::SIGINT] as $name => $signal) {
            foreach (['sleep', 'compute'] as $work) {
                yield $name . ' during ' . $work => [$signal, $work];
            }
        }
    }

    #[DataProvider('signalProvider')]
    public function testEndsTheOpenSpansAsFailedAndExportsThemOnASignal(int $signal, string $work): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_WORK' => $work]);

        $process->waitForLine('ready');
        $process->signal($signal);
        $result = $process->wait();

        self::assertSame(128 + $signal, $result['exitCode'], $process->errorOutput());
        self::assertSame("installed: true\nready\n", $result['output']);
        self::assertSame('', $process->errorOutput());
        $statuses = array_column($collector->spans(), 'status', 'name');
        ksort($statuses);
        $failed = ['message' => 'terminated by signal ' . $signal, 'code' => 'STATUS_CODE_ERROR'];
        self::assertEquals(['finished' => [], 'my-script' => $failed, 'work' => $failed], $statuses);
        self::assertCount(3, $collector->spans());
    }

    public function testDoesNotRunFinallyBlocks(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_WORK' => 'finally']);

        $process->waitForLine('ready');
        $process->signal(self::SIGTERM);

        self::assertSame("installed: true\nready\n", $process->wait()['output']);
        self::assertCount(3, $collector->spans());
    }

    public function testPhpAssertionsReportTheScopeThatTheScriptCouldNotDetach(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_WORK' => 'sleep'], assertions: 1);

        $process->waitForLine('ready');
        $process->signal(self::SIGTERM);
        $result = $process->wait();

        self::assertSame(143, $result['exitCode'], $process->errorOutput());
        self::assertSame(1, substr_count($result['output'], 'Notice: Scope: missing call to Scope::detach()'));
        self::assertCount(3, $collector->spans());
    }

    public static function endWithAssertionsProvider(): Generator
    {
        yield 'SIGTERM' => ['sleep', self::SIGTERM, 143];
        yield 'exit with a code' => ['exit', null, 4];
    }

    #[DataProvider('endWithAssertionsProvider')]
    public function testTheScopesOfThePackageReportNothingWhilePhpAssertionsAreOn(
        string $work,
        ?int $signal,
        int $exitCode,
    ): void {
        $collector = new Collector();
        $process = $this->startScript(
            $collector->url(),
            ['TEST_WORK' => $work, 'TEST_OWN_SCOPE' => 'false'],
            assertions: 1,
            iniSettings: ['display_errors=stderr', 'error_reporting=' . (E_ALL & ~E_DEPRECATED)],
        );

        if ($signal !== null) {
            $process->waitForLine('ready');
            $process->signal($signal);
        }
        $result = $process->wait();

        self::assertSame($exitCode, $result['exitCode'], $process->errorOutput());
        self::assertSame("installed: true\nready\n", $result['output']);
        self::assertSame('', $process->errorOutput());
        self::assertContains('my-script', $collector->spanNames());
    }

    public static function signalWithoutInstallProvider(): Generator
    {
        yield 'SIGTERM' => [self::SIGTERM];
        yield 'SIGINT' => [self::SIGINT];
    }

    #[DataProvider('signalWithoutInstallProvider')]
    public function testASignalLosesTheSpansOfAScriptWithoutIt(int $signal): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_INSTALL' => 'false', 'TEST_WORK' => 'sleep']);

        $process->waitForLine('ready');
        $process->signal($signal);

        self::assertSame($signal, $process->wait()['killedBy']);
        self::assertSame([], $collector->requestPaths());
    }

    public function testASecondSignalDoesNotCutTheShutdownShort(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_WORK' => 'sleep', 'TEST_SLOW_SHUTDOWN' => 'true']);

        $process->waitForLine('ready');
        $process->signal(self::SIGTERM);
        $process->waitForLine('shutting down');
        $process->signal(self::SIGINT);
        $process->signal(self::SIGTERM);
        $result = $process->wait();

        self::assertSame(143, $result['exitCode'], $process->errorOutput());
        self::assertStringEndsWith("shut down\n", $result['output']);
        self::assertSame(
            'terminated by signal 15',
            array_column($collector->spans(), 'status', 'name')['my-script']['message'] ?? null,
        );
    }

    public function testASignalAfterTheEndOfTheScriptChangesNothing(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_WORK' => 'nothing', 'TEST_SLOW_SHUTDOWN' => 'true']);

        $process->waitForLine('shutting down');
        $process->signal(self::SIGTERM);
        $result = $process->wait();

        self::assertSame(0, $result['exitCode'], $process->errorOutput());
        self::assertStringEndsWith("done\nshutting down\nshut down\n", $result['output']);
        self::assertSame([], array_column($collector->spans(), 'status', 'name')['my-script']);
        self::assertCount(3, $collector->spans());
    }

    public function testAStalledCollectorDelaysTheExitOnlyByTheExportTimeout(): void
    {
        $collector = new StalledServer();
        $process = $this->startScript($collector->url(), ['TEST_WORK' => 'sleep']);

        $process->waitForLine('ready');
        $start = hrtime(true);
        $process->signal(self::SIGTERM);
        $result = $process->wait();
        $seconds = (hrtime(true) - $start) / 1_000_000_000;

        self::assertSame(143, $result['exitCode'], $process->errorOutput());
        self::assertSame(1, $collector->countConnections());
        self::assertGreaterThanOrEqual(0.2, $seconds);
        // far under the 10 s that the SDK would wait
        self::assertLessThan(1.5, $seconds);
    }

    public function testLeavesASignalThatTheScriptIgnoresAsItIs(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_BEFORE' => 'ignores SIGINT']);

        $process->waitForLine('ready');
        $process->signal(self::SIGINT);
        $result = $process->wait();

        self::assertSame(0, $result['exitCode'], $process->errorOutput());
        self::assertSame("installed: true\nready\ndone\n", $result['output']);
        self::assertSame('', $process->errorOutput());
    }

    public function testInstallsNothingWhenTheScriptIgnoresBothSignals(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_BEFORE' => 'ignores both']);

        $process->waitForLine('ready');
        $process->signal(self::SIGTERM);

        self::assertSame("installed: false\nready\ndone\n", $process->wait()['output']);
    }

    public function testWarnsWhenItReplacesAHandlerOfTheScript(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), [
            'TEST_BEFORE' => 'handles SIGTERM',
            'TEST_WORK' => 'sleep',
        ], iniSettings: ['log_errors=1', 'error_log=/dev/stderr']);

        $process->waitForLine('ready');
        $process->signal(self::SIGTERM);
        $result = $process->wait();

        self::assertSame(143, $result['exitCode'], $process->errorOutput());
        self::assertSame("installed: true\nready\n", $result['output']);
        self::assertSame(1, substr_count($process->errorOutput(), 'replaces the handler of signal 15'));
    }

    public function testASecondInstallChangesNothing(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_BEFORE' => 'installed', 'TEST_WORK' => 'sleep']);

        $process->waitForLine('ready');
        $process->signal(self::SIGTERM);
        $result = $process->wait();

        self::assertSame(143, $result['exitCode'], $process->errorOutput());
        self::assertSame("installed: true\nready\n", $result['output']);
        self::assertSame('', $process->errorOutput());
    }

    public function testExitsWithTheSameCodeWithTheSdkDisabled(): void
    {
        $collector = new Collector();
        $process = $this->startScript($collector->url(), ['TEST_WORK' => 'sleep', 'OTEL_SDK_DISABLED' => 'true']);

        $process->waitForLine('ready');
        $process->signal(self::SIGTERM);

        self::assertSame(143, $process->wait()['exitCode'], $process->errorOutput());
        self::assertSame([], $collector->requestPaths());
        self::assertSame('', $process->errorOutput());
    }

    public function testDoesNothingOutsideTheCommandLine(): void
    {
        $server = new WebServer(__DIR__ . '/../../Support/app/web-signal.php', []);

        self::assertSame('false', file_get_contents($server->url()));
    }

    /**
     * @param array<string, string> $environment
     * @param list<string> $iniSettings
     */
    private function startScript(
        string $collectorUrl,
        array $environment,
        int $assertions = -1,
        array $iniSettings = [],
    ): SignalledProcess {
        return new SignalledProcess(
            'signal',
            $environment + [
                'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
                'OTEL_EXPORTER_OTLP_ENDPOINT' => $collectorUrl,
            ],
            // -1 is the production setting: without it, a script that ends before it detaches a scope prints
            // a notice
            [
                'zend.assertions=' . $assertions,
                // the oldest versions of some packages raise deprecations on new versions of PHP
                'error_reporting=' . (E_ALL & ~E_DEPRECATED),
                ...$iniSettings,
            ],
        );
    }
}

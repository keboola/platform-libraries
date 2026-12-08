<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Testing;

use Closure;
use Generator;
use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Keboola\OpenTelemetryBundle\Testing\TelemetryExportTestCase;
use Keboola\OpenTelemetryBundle\Tests\Support\ExportApp\ExportKernel;
use PHPUnit\Framework\AssertionFailedError;
use PHPUnit\Framework\Attributes\DataProvider;
use Symfony\Component\Filesystem\Filesystem;

/**
 * The export check, used on a small application that each test writes to a directory of its own.
 */
class TelemetryExportTestCaseTest extends TelemetryExportTestCase
{
    private const BUNDLES = [
        'Symfony\Bundle\FrameworkBundle\FrameworkBundle',
        'Symfony\Bundle\MonologBundle\MonologBundle',
    ];

    private string $directory;

    protected function setUp(): void
    {
        $this->directory = sys_get_temp_dir() . '/export-app-' . bin2hex(random_bytes(8));
        $autoload = var_export(dirname(__DIR__, 3) . '/vendor/autoload.php', true);
        $this->write('vendor/autoload.php', "<?php\nreturn require $autoload;\n");
        $this->write('.env', "APP_ENV=dev\n");
        $this->write('bin/console', <<<'PHP'
            #!/usr/bin/env php
            <?php
            require dirname(__DIR__) . '/vendor/autoload.php';
            (new Symfony\Component\Dotenv\Dotenv())->usePutenv()->bootEnv(dirname(__DIR__) . '/.env');
            if ($_SERVER['APP_ENV'] !== 'test') {
                fwrite(STDERR, 'The environment is ' . $_SERVER['APP_ENV']);
                exit(1);
            }
            if (getenv('TEST_APP_CONSOLE_CHECK') === 'broken' && in_array('debug:container', $argv, true)) {
                fwrite(STDERR, 'the container cannot be listed');
                exit(3);
            }
            if (getenv('TEST_APP_CONSOLE_CHECK') === 'noisy' && in_array('debug:container', $argv, true)) {
                echo "a line of the application\n";
            }
            $kernel = new Keboola\OpenTelemetryBundle\Tests\Support\ExportApp\ExportKernel(
                'test',
                (bool) $_SERVER['APP_DEBUG'],
            );
            (new Symfony\Bundle\FrameworkBundle\Console\Application($kernel))->run();
            PHP);
        $this->registerBundles([...self::BUNDLES, KeboolaOpenTelemetryBundle::class]);
    }

    protected function tearDown(): void
    {
        (new Filesystem())->remove($this->directory);
    }

    protected function projectDirectory(): string
    {
        return $this->directory;
    }

    public static function logFormatProvider(): Generator
    {
        yield 'JSON lines on the error output' => ['json'];
        yield 'text lines on the standard output' => ['line'];
    }

    #[DataProvider('logFormatProvider')]
    public function testPassesForARequestOfAnApplicationThatIsSetUp(string $logs): void
    {
        $this->assertRequestIsExported(ExportKernel::class, '/health-check', ['TEST_APP_LOGS' => $logs]);
    }

    public function testPassesForACommandOfAnApplicationThatIsSetUp(): void
    {
        $this->assertCommandIsExported();
    }

    public function testTheApplicationRunsInTheTestEnvironmentWhateverTheTestsLoadedFromDotEnv(): void
    {
        $this->withEnvironment(['APP_ENV' => 'dev', 'SYMFONY_DOTENV_VARS' => 'APP_ENV'], function (): void {
            $this->assertRequestIsExported(ExportKernel::class, '/health-check');
            $this->assertCommandIsExported();
        });
    }

    public function testFailsForARequestWhenTheBundleIsNotRegistered(): void
    {
        $this->registerBundles(self::BUNDLES);

        // checkLogs: false: without the bundle, the span of the request is still exported
        $message = $this->failureOf(
            fn() => $this->assertRequestIsExported(ExportKernel::class, '/health-check', checkLogs: false),
        );

        self::assertStringContainsString('KeboolaOpenTelemetryBundle is not registered', $message);
        self::assertStringContainsString('config/bundles.php', $message);
    }

    public function testFailsForACommandWhenTheBundleIsNotRegistered(): void
    {
        $this->registerBundles(self::BUNDLES);

        // the switch of a developer's shell would trace the command also without the bundle
        $this->withEnvironment(['KBC_OTEL_TRACE_CLI' => 'on'], function (): void {
            $message = $this->failureOf(fn() => $this->assertCommandIsExported());

            self::assertStringContainsString('KeboolaOpenTelemetryBundle is not registered', $message);
        });
    }

    public static function commandsTracedWithoutTheBundleProvider(): Generator
    {
        yield 'the switch in php.ini' => ['ini/trace.ini', 'KBC_OTEL_TRACE_CLI="on"'];
        yield 'the switch in .env' => ['.env', 'KBC_OTEL_TRACE_CLI=on'];
    }

    #[DataProvider('commandsTracedWithoutTheBundleProvider')]
    public function testFailsForACommandThatIsTracedWithoutTheBundle(string $file, string $setting): void
    {
        $this->registerBundles(self::BUNDLES);
        $this->write($file, "APP_ENV=dev\n" . $setting . "\n");

        $message = $this->failureOf(
            fn() => $this->assertCommandIsExported('about', ['PHP_INI_SCAN_DIR' => ':' . $this->directory . '/ini']),
        );

        self::assertStringContainsString('KeboolaOpenTelemetryBundle is not registered', $message);
        self::assertStringContainsString('config/bundles.php', $message);
    }

    public function testWhatTheTestsHaveInTheirEnvironmentWinsOverDotEnv(): void
    {
        $this->write('.env', "APP_ENV=dev\nTEST_APP_LOGS=\"without extra\"\n");

        $loaded = ['TEST_APP_LOGS' => 'json', 'SYMFONY_DOTENV_VARS' => 'TEST_APP_LOGS'];
        $this->withEnvironment($loaded, function (): void {
            $this->assertRequestIsExported(ExportKernel::class, '/health-check');
        });
    }

    public static function exportTurnedOffProvider(): Generator
    {
        $settings = ['OTEL_SDK_DISABLED' => 'true', 'OTEL_TRACES_EXPORTER' => 'none'];
        $settings['OTEL_TRACES_SAMPLER'] = 'always_off';
        foreach ($settings as $name => $value) {
            yield $name . ' in .env' => ['.env', $name . '=' . $value];
            // php.ini makes an unquoted none empty
            yield $name . ' in php.ini' => ['ini/export.ini', $name . '="' . $value . '"'];
        }
    }

    #[DataProvider('exportTurnedOffProvider')]
    public function testFailsWhenDotEnvOrPhpIniTurnsTheExportOff(string $file, string $setting): void
    {
        $this->write($file, "APP_ENV=dev\n" . $setting . "\n");
        // the leading colon keeps the ini files of the image
        $environment = ['PHP_INI_SCAN_DIR' => ':' . $this->directory . '/ini'];

        $messages = [
            $this->failureOf(
                fn() => $this->assertRequestIsExported(ExportKernel::class, '/health-check', $environment),
            ),
            $this->failureOf(fn() => $this->assertCommandIsExported('about', $environment)),
        ];

        foreach ($messages as $message) {
            self::assertStringContainsString('No span was exported', $message);
            self::assertStringContainsString(
                'OTEL_SDK_DISABLED, OTEL_TRACES_EXPORTER and OTEL_TRACES_SAMPLER',
                $message,
            );
        }
    }

    public function testFailsForAKernelThatDoesNotTerminate(): void
    {
        $message = $this->failureOf(fn() => $this->assertRequestIsExported(
            ExportKernel::class,
            '/health-check',
            ['TEST_APP_TERMINATE' => 'off'],
        ));

        self::assertStringContainsString('has no http.response.status_code', $message);
        self::assertStringContainsString('terminate()', $message);
    }

    public function testFailsForARequestWhenTheExportIsOff(): void
    {
        $message = $this->failureOf(fn() => $this->assertRequestIsExported(
            ExportKernel::class,
            '/health-check',
            ['OTEL_TRACES_EXPORTER' => 'none'],
        ));

        self::assertStringContainsString('No span was exported', $message);
    }

    public function testFailsForACommandWhenTheExportIsOff(): void
    {
        $message = $this->failureOf(
            fn() => $this->assertCommandIsExported('about', ['OTEL_TRACES_EXPORTER' => 'none']),
        );

        self::assertStringContainsString('No span was exported', $message);
    }

    public function testShowsWhatTheSdkLoggedWhenTheExportFails(): void
    {
        $message = $this->failureOf(fn() => $this->assertCommandIsExported(
            'about',
            ['OTEL_EXPORTER_OTLP_TRACES_ENDPOINT' => 'http://127.0.0.1:1/v1/traces'],
        ));

        self::assertStringContainsString('No span was exported', $message);
        self::assertStringContainsString('OpenTelemetry: [error]', $message);
    }

    public function testFailsForACommandThatTheApplicationDoesNotTrace(): void
    {
        $message = $this->failureOf(fn() => $this->assertCommandIsExported('cache:pool:list'));

        self::assertStringContainsString('No span was exported', $message);
        self::assertStringContainsString('console.untraced_commands', $message);
    }

    public function testShowsTheErrorOfARequestThatFails(): void
    {
        $message = $this->failureOf(fn() => $this->assertRequestIsExported(ExportKernel::class, '/broken'));

        self::assertStringContainsString('GET /broken answered 500', $message);
        self::assertStringContainsString('the database of the app is gone', $message);
    }

    public function testShowsTheOutputOfARequestThatEndsTheProcess(): void
    {
        $message = $this->failureOf(fn() => $this->assertRequestIsExported('App\MissingKernel', '/health-check'));

        self::assertStringContainsString('The request did not finish', $message);
        self::assertStringContainsString('Class "App\MissingKernel" not found', $message);
    }

    public function testShowsTheOutputOfACommandThatFails(): void
    {
        $message = $this->failureOf(fn() => $this->assertCommandIsExported('app:missing'));

        self::assertStringContainsString('bin/console app:missing ended with exit code 1', $message);
        self::assertStringContainsString('There are no commands defined in the "app" namespace', $message);
    }

    public function testFailsWhenTheTraceOfTheCallerIsNotContinued(): void
    {
        $this->write('.env', "APP_ENV=dev\nOTEL_PROPAGATORS=none\n");

        $message = $this->failureOf(
            fn() => $this->assertRequestIsExported(ExportKernel::class, '/health-check'),
        );

        self::assertStringContainsString('does not continue the incoming traceparent', $message);
        self::assertStringContainsString('OTEL_PROPAGATORS', $message);
    }

    public function testFailsWhenTheLogLineHasNoTraceId(): void
    {
        $message = $this->failureOf(fn() => $this->assertRequestIsExported(
            ExportKernel::class,
            '/health-check',
            ['TEST_APP_LOGS' => 'without extra'],
        ));

        self::assertStringContainsString('has no trace id', $message);
    }

    public function testFailsWhenTheLogLineIsNotInTheOutputUnlessLogsAreNotChecked(): void
    {
        $message = $this->failureOf(fn() => $this->assertRequestIsExported(
            ExportKernel::class,
            '/health-check',
            ['TEST_APP_LOGS' => 'file'],
        ));

        self::assertStringContainsString('is not in the output', $message);
        self::assertStringContainsString('level error of the channel app', $message);
        self::assertStringContainsString('checkLogs: false', $message);
        $this->assertRequestIsExported(
            ExportKernel::class,
            '/health-check',
            ['TEST_APP_LOGS' => 'file'],
            checkLogs: false,
        );
    }

    public function testChecksTheLogsOfAnApplicationWithoutFrameworkTest(): void
    {
        $this->assertRequestIsExported(
            ExportKernel::class,
            '/health-check',
            ['TEST_APP_FRAMEWORK_TEST' => 'off'],
        );
    }

    public static function frameworkTestProvider(): Generator
    {
        yield 'with framework.test' => ['on'];
        yield 'without framework.test' => ['off'];
    }

    #[DataProvider('frameworkTestProvider')]
    public function testSaysThatItCannotCheckTheLogsOfAnEnvironmentWithAnotherName(string $frameworkTest): void
    {
        $environment = ['TEST_APP_ENVIRONMENT' => 'acceptance', 'TEST_APP_FRAMEWORK_TEST' => $frameworkTest];

        $message = $this->failureOf(
            fn() => $this->assertRequestIsExported(ExportKernel::class, '/health-check', $environment),
        );

        self::assertStringContainsString('cannot reach the logger', $message);
        self::assertStringContainsString('"acceptance"', $message);
        self::assertStringContainsString('checkLogs: false', $message);
    }

    public function testChecksTheBundleOfACommandWithDebugOffAndACachedContainer(): void
    {
        $this->assertCommandIsExported('about', ['APP_DEBUG' => '0']);
        $this->assertCommandIsExported('about', ['APP_DEBUG' => '0']);

        $this->registerBundles(self::BUNDLES);
        (new Filesystem())->remove($this->directory . '/var');
        $environment = ['APP_DEBUG' => '0', 'KBC_OTEL_TRACE_CLI' => 'on'];
        foreach (['built', 'cached'] as $container) {
            $message = $this->failureOf(fn() => $this->assertCommandIsExported('about', $environment));
            self::assertStringContainsString('KeboolaOpenTelemetryBundle is not registered', $message, $container);
        }
    }

    public function testSaysThatItCannotCheckTheBundleWhenTheConsoleFailsToListTheParameters(): void
    {
        $message = $this->failureOf(
            fn() => $this->assertCommandIsExported('about', ['TEST_APP_CONSOLE_CHECK' => 'broken']),
        );

        self::assertStringContainsString('Cannot check that KeboolaOpenTelemetryBundle is registered', $message);
        self::assertStringContainsString('exit code 3', $message);
        self::assertStringContainsString('the container cannot be listed', $message);
        self::assertStringNotContainsString('is not registered', $message);
    }

    public function testChecksTheBundleWhenTheApplicationPrintsOtherLinesBeforeTheParameters(): void
    {
        $this->assertCommandIsExported('about', ['TEST_APP_CONSOLE_CHECK' => 'noisy']);
    }

    public function testLoadsTheBootstrapFileBeforeTheRequest(): void
    {
        // its variables must not reach those of the script that runs the request
        $this->write('tests/app-bootstrap.php', <<<'PHP'
            <?php
            define('EXPORT_APP_BOOTSTRAPPED', $_SERVER['APP_ENV']);
            $path = $kernelClass = $resultFile = $logMessage = $traceparent = 'overwritten';
            PHP);

        foreach (['tests/app-bootstrap.php', $this->directory . '/tests/app-bootstrap.php'] as $bootstrap) {
            $this->assertRequestIsExported(
                ExportKernel::class,
                '/health-check',
                ['TEST_APP_NEEDS_BOOTSTRAP' => 'on'],
                bootstrap: $bootstrap,
            );
        }
    }

    public function testFailsForABootstrapFileThatDoesNotExist(): void
    {
        $message = $this->failureOf(fn() => $this->assertRequestIsExported(
            ExportKernel::class,
            '/health-check',
            bootstrap: 'tests/missing.php',
        ));

        self::assertStringContainsString('The bootstrap file tests/missing.php does not exist', $message);
    }

    public function testPassesForACommandOfAnApplicationThatTurnsTheSwitchOn(): void
    {
        $this->write('.env', "APP_ENV=dev\nKBC_OTEL_TRACE_CLI=on\n");

        $this->assertCommandIsExported();
    }

    public function testSaysThatTheExtensionIsMissing(): void
    {
        $script = <<<'PHP'
            require $argv[1];
            $test = new class ('probe') extends Keboola\OpenTelemetryBundle\Testing\TelemetryExportTestCase {
                public function probe(): void
                {
                    $this->assertCommandIsExported();
                }
            };
            try {
                $test->probe();
            } catch (PHPUnit\Framework\AssertionFailedError $e) {
                echo $e->getMessage();
            }
            PHP;
        // -n: no php.ini, so no extension that is not built in
        $process = proc_open(
            [PHP_BINARY, '-n', '-d', 'display_errors=0', '-r', $script, dirname(__DIR__, 3) . '/vendor/autoload.php'],
            [1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
            $pipes,
        );
        self::assertNotFalse($process);
        /** @var array{1: resource, 2: resource} $pipes */
        $output = (string) stream_get_contents($pipes[1]);
        stream_get_contents($pipes[2]);
        proc_close($process);

        self::assertStringContainsString('The PHP extension opentelemetry is not loaded', $output);
    }

    /**
     * @param list<string> $classes
     */
    private function registerBundles(array $classes): void
    {
        $bundles = array_fill_keys($classes, ['all' => true]);
        $this->write('config/bundles.php', "<?php\nreturn " . var_export($bundles, true) . ";\n");
    }

    private function write(string $file, string $content): void
    {
        (new Filesystem())->dumpFile($this->directory . '/' . $file, $content);
    }

    /**
     * @param array<string, string> $environment of the process of the tests
     * @param Closure(): void $test
     */
    private function withEnvironment(array $environment, Closure $test): void
    {
        $before = array_map(getenv(...), array_combine(array_keys($environment), array_keys($environment)));
        foreach ($environment as $name => $value) {
            putenv($name . '=' . $value);
        }
        try {
            $test();
        } finally {
            foreach ($before as $name => $value) {
                putenv($value === false ? $name : $name . '=' . $value);
            }
        }
    }

    /**
     * @param Closure(): void $assertion
     */
    private function failureOf(Closure $assertion): string
    {
        try {
            $assertion();
        } catch (AssertionFailedError $e) {
            return $e->getMessage();
        }
        self::fail('The assertion passed');
    }
}

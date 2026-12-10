<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Sdk\Suppression\ExcludedRequest;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Filesystem\Filesystem;

/**
 * Record 0050: OTEL_PHP_EXCLUDED_URLS for each request of a kernel in a long running process.
 */
class ExcludedRequestTest extends TestCase
{
    /**
     * @return Generator<string, array{list<string>, string, bool}>
     */
    public static function matchProvider(): Generator
    {
        yield 'the end of the path' => [['/health-check$'], '/health-check', true];
        yield 'not the start of a longer path' => [['/health-check$'], '/health-check/deep', false];
        yield 'the query string is part of the URI' => [['/health-check$'], '/health-check?probe=1', false];
        yield 'an unanchored entry matches anywhere' => [['health'], '/api/health-check?probe=1', true];
        yield 'any entry' => [['^/metrics', '/health-check$'], '/health-check', true];
        yield 'an escaped pipe is a literal one' => [['^/a\\|b$'], '/a|b', true];
        yield 'no entry' => [[], '/health-check', false];
    }

    /**
     * @param list<string> $patterns
     */
    #[DataProvider('matchProvider')]
    public function testMatchesAsTheSdkDoes(array $patterns, string $uri, bool $expected): void
    {
        self::assertSame($expected, ExcludedRequest::matches($patterns, $uri));
    }

    public function testAWebServerThatStartedPhpForAnExcludedUrlSetsUpNoSdk(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check', [
            'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
            'TEST_REQUEST_URI' => '/health-check',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame('OpenTelemetry\API\Trace\NoopTracerProvider', $process->result()['tracerProvider']);
        self::assertSame([], $collector->spanNames());
        self::assertSame('', $process->errorOutput);
    }

    public function testAWebServerThatStartedPhpForAnotherUrlTracesTheRequest(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/next', [
            'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
            'TEST_REQUEST_URI' => '/next',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertEqualsCanonicalizing(['work of /next', 'terminate of /next', 'GET'], $collector->spanNames());
    }

    public function testAnInvalidEntryIsDroppedWithAWarningAndTheOthersStayInForce(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check,/next', [
            'OTEL_PHP_EXCLUDED_URLS' => '(,/health-check$',
        ], ['display_errors=stderr']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringContainsString(
            'OTEL_PHP_EXCLUDED_URLS has an invalid regular expression: (',
            $process->errorOutput,
        );
        self::assertStringNotContainsString('Compilation failed', $process->errorOutput);
        self::assertEqualsCanonicalizing(['work of /next', 'terminate of /next', 'GET'], $collector->spanNames());
    }

    public function testAnEmptyEntryExcludesEveryRequestAndWarnsOnce(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check,/next', [
            'OTEL_PHP_EXCLUDED_URLS' => '^/health-check$,',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame(
            1,
            substr_count(
                $process->errorOutput,
                'An empty entry in OTEL_PHP_EXCLUDED_URLS matches every URL: no request is traced',
            ),
            $process->errorOutput,
        );
        self::assertSame([], $collector->spanNames());
    }

    public function testASpanAfterAnExcludedRequestHasEndedIsMade(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/next,/health-check', [
            'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
            'TEST_AFTER' => '1',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertContains('after the requests', $collector->spanNames());
    }

    public function testAnApplicationKernelThatExtendsKernelServesExcludedAndNormalRequests(): void
    {
        $collector = new Collector();
        $directory = sys_get_temp_dir() . '/framework-kernel-' . bin2hex(random_bytes(6));
        (new Filesystem())->mkdir($directory);

        try {
            $process = $this->process($collector, '/health-check,/next,/health-check,/next', [
                'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
                'TEST_KERNEL' => 'framework',
                'TEST_KERNEL_DIRECTORY' => $directory,
            ]);
        } finally {
            (new Filesystem())->remove($directory);
        }

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertEqualsCanonicalizing(['work of /next', 'GET', 'work of /next', 'GET'], $collector->spanNames());
    }

    public function testAWebServerProcessWithAnInvalidEntryGetsTheWarningOfTheSdkOnly(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/next', [
            'OTEL_PHP_EXCLUDED_URLS' => '(,/health-check$',
            'TEST_REQUEST_URI' => '/next',
        ], ['display_errors=stderr']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame(1, substr_count($process->errorOutput, 'Compilation failed'), $process->errorOutput);
    }

    public function testWithoutExcludedUrlsEveryRequestIsTraced(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check,/next', ['OTEL_PHP_EXCLUDED_URLS' => '']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertCount(6, $collector->spans());
    }

    public function testAnExcludedRequestThatFailsWithoutTerminateLeavesNothingForTheNextRequest(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check,/next', [
            'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
            'TEST_THROW' => '/health-check',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertEqualsCanonicalizing(['work of /next', 'terminate of /next', 'GET'], $collector->spanNames());
    }

    public function testARequestThatFailsWithoutTerminateDoesNotExcludeTheNextOneThatIsExcluded(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/next,/health-check,/other', [
            'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
            'TEST_THROW' => '/next',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertEqualsCanonicalizing(
            ['work of /next', 'GET', 'work of /other', 'terminate of /other', 'GET'],
            $collector->spanNames(),
        );
    }

    public function testASubRequestOfAnExcludedRequestMakesNoSpansEither(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check', [
            'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
            'TEST_SUB' => '/forwarded',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testASubRequestToAnExcludedUrlDoesNotExcludeItsRequest(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/next', [
            'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
            'TEST_SUB' => '/health-check',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertContains('work of sub-request /health-check', $collector->spanNames());
        self::assertContains('terminate of /next', $collector->spanNames());
    }

    public function testTheTerminateListenersOfAnExcludedRequestMakeNoSpans(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check', ['OTEL_PHP_EXCLUDED_URLS' => '/health-check$']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertSame([], $collector->spanNames());
    }

    public function testTheTerminateListenersOfARequestStayUnderItsServerSpan(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check,/next', ['OTEL_PHP_EXCLUDED_URLS' => '/health-check$']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertSame($spans['GET']['spanId'], $spans['terminate of /next']['parentSpanId']);
    }

    public function testACommandLineScriptIsNotChangedByTheSetting(): void
    {
        $collector = new Collector();

        $process = PhpProcess::run('span-limit', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'OTEL_PHP_EXCLUDED_URLS' => '.',
            'TEST_CASE' => 'children',
            'TEST_CHILDREN' => '2',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertCount(3, $collector->spans());
    }

    public function testAnotherSuppressionStrategyWarnsThatExcludedUrlsAreNotApplied(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check', [
            'OTEL_PHP_EXCLUDED_URLS' => '/health-check$',
            'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY' => 'spankind',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringContainsString('excluded URLs', $process->errorOutput);
        self::assertCount(3, $collector->spans());
    }

    /**
     * @param array<string, string> $environment
     * @param list<string> $iniSettings
     */
    private function process(
        Collector $collector,
        string $paths,
        array $environment,
        array $iniSettings = [],
    ): PhpProcess {
        return PhpProcess::run('excluded-urls', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_PATHS' => $paths,
        ], $iniSettings);
    }
}

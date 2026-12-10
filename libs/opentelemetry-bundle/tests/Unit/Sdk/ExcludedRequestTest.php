<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Sdk\Suppression\ExcludedRequest;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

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
        self::assertEqualsCanonicalizing(['work of /next', 'GET'], $collector->spanNames());
    }

    public function testAnInvalidEntryIsDroppedWithAWarningAndTheOthersStayInForce(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check,/next', [
            'OTEL_PHP_EXCLUDED_URLS' => '(,/health-check$',
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringContainsString(
            'OTEL_PHP_EXCLUDED_URLS has an invalid regular expression: (',
            $process->errorOutput,
        );
        self::assertStringNotContainsString('preg_match', $process->errorOutput);
        self::assertEqualsCanonicalizing(['work of /next', 'GET'], $collector->spanNames());
    }

    public function testWithoutExcludedUrlsEveryRequestIsTraced(): void
    {
        $collector = new Collector();

        $process = $this->process($collector, '/health-check,/next', ['OTEL_PHP_EXCLUDED_URLS' => '']);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertCount(4, $collector->spans());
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
        self::assertCount(2, $collector->spans());
    }

    /**
     * @param array<string, string> $environment
     */
    private function process(Collector $collector, string $paths, array $environment): PhpProcess
    {
        return PhpProcess::run('excluded-urls', $environment + [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_PATHS' => $paths,
        ]);
    }
}

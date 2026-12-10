<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\RoadRunner;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\RoadRunner;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A real RoadRunner worker that serves several requests with a runner of the application, which knows nothing
 * about the package. The only settings of the test are the endpoint, the switch that turns the SDK on and a
 * generous export timeout.
 */
class RoadRunnerTest extends TestCase
{
    private const SAMPLED_TRACE = '0af7651916cd43dd8448eb211c80319c';
    private const UNSAMPLED_TRACE = '1af7651916cd43dd8448eb211c80319c';
    private const CALLER_SPAN = 'b7ad6b7169203331';

    private Collector $collector;

    protected function setUp(): void
    {
        parent::setUp();
        $this->collector = new Collector();
    }

    public function testExportsEachRequestBeforeTheWorkerTakesTheNextOne(): void
    {
        $roadRunner = $this->roadRunner();

        $first = $roadRunner->request('/first');
        $this->waitForExports(1);
        $second = $roadRunner->request('/second');
        $this->waitForExports(2);

        self::assertSame([200, 200], [$first['status'], $second['status']]);
        self::assertSame($first['body']['pid'], $second['body']['pid'], 'Both requests need the same worker');
        self::assertSame(
            ['work of first', 'GET first', 'work of second', 'GET second'],
            $this->collector->spanNames(),
        );
        $spans = $this->spansByName();
        $this->assertIsARoot($spans['GET first']);
        $this->assertIsARoot($spans['GET second']);
        self::assertNotSame($spans['GET first']['traceId'], $spans['GET second']['traceId']);
        self::assertSame($spans['GET second']['spanId'], $spans['work of second']['parentSpanId']);
    }

    public function testAnExcludedUrlMakesNoSpansAndTheNextRequestIsTraced(): void
    {
        $roadRunner = $this->roadRunner(['OTEL_PHP_EXCLUDED_URLS' => '/health-check$,^/metrics']);

        $excluded = $roadRunner->request('/health-check');
        $next = $roadRunner->request('/next');
        $this->waitForExports(1);
        $roadRunner->stop();

        self::assertSame([200, 200], [$excluded['status'], $next['status']]);
        self::assertSame($excluded['body']['pid'], $next['body']['pid'], 'Both requests need the same worker');
        self::assertSame(['work of next', 'GET next'], $this->collector->spanNames());
        $spans = $this->spansByName();
        $this->assertIsARoot($spans['GET next']);
        self::assertSame($spans['GET next']['spanId'], $spans['work of next']['parentSpanId']);
    }

    public function testARequestIsTracedAndTheExcludedOneAfterItIsNot(): void
    {
        $roadRunner = $this->roadRunner(['OTEL_PHP_EXCLUDED_URLS' => '/health-check$,^/metrics']);

        $roadRunner->request('/first');
        $this->waitForExports(1);
        $roadRunner->request('/metrics');
        $roadRunner->request('/health-check');
        $roadRunner->request('/second');
        $this->waitForExports(2);
        $roadRunner->stop();

        self::assertSame(
            ['work of first', 'GET first', 'work of second', 'GET second'],
            $this->collector->spanNames(),
        );
    }

    public function testAnExcludedUrlMakesNoSpansWhenTheCallerSampledIt(): void
    {
        $roadRunner = $this->roadRunner(['OTEL_PHP_EXCLUDED_URLS' => '/health-check$']);

        $roadRunner->request('/health-check', [
            'traceparent' => sprintf('00-%s-%s-01', self::SAMPLED_TRACE, self::CALLER_SPAN),
        ]);
        $roadRunner->request('/next');
        $this->waitForExports(1);
        $roadRunner->stop();

        self::assertSame(['work of next', 'GET next'], $this->collector->spanNames());
        $next = $this->spansByName()['GET next'];
        $this->assertIsARoot($next);
        self::assertNotSame(self::base64(self::SAMPLED_TRACE), $next['traceId']);
    }

    public function testTheQueryStringIsPartOfTheUrlThatIsMatched(): void
    {
        $roadRunner = $this->roadRunner(['OTEL_PHP_EXCLUDED_URLS' => '/health-check$']);

        $roadRunner->request('/health-check?probe=1');
        $this->waitForExports(1);
        $roadRunner->stop();

        self::assertSame(['work of health-check', 'GET health-check'], $this->collector->spanNames());
    }

    public function testAnUnsampledRequestDoesNotBecomeTheParentOfTheNextOne(): void
    {
        // the default of the package records every request, whatever the caller decided
        $roadRunner = $this->roadRunner(['OTEL_TRACES_SAMPLER' => 'parentbased_always_on']);

        $roadRunner->request('/unsampled', [
            'traceparent' => sprintf('00-%s-%s-00', self::UNSAMPLED_TRACE, self::CALLER_SPAN),
        ]);
        $roadRunner->request('/next');
        $this->waitForExports(1);
        $roadRunner->stop();

        self::assertSame(['work of next', 'GET next'], $this->collector->spanNames());
        $next = $this->spansByName()['GET next'];
        $this->assertIsARoot($next);
        self::assertNotSame(self::base64(self::UNSAMPLED_TRACE), $next['traceId']);
    }

    public function testTracesTheMethodsOfEveryRequestUnderItsOwnRoot(): void
    {
        $roadRunner = $this->roadRunner();

        $statuses = [];
        foreach (['/traced', '/traced-leak', '/traced'] as $index => $path) {
            $statuses[] = $roadRunner->request($path)['status'];
            $this->waitForExports($index + 1);
        }
        $roadRunner->stop();

        self::assertSame([200, 500, 200], $statuses);
        $spans = $this->collector->spans();
        $servers = array_values(array_filter($spans, static fn(array $span): bool => $span['name'] === 'GET traced'));
        $marked = array_values(array_filter($spans, static fn(array $span): bool => $span['name'] === 'marked step'));
        $traced = array_values(array_filter($spans, static fn(array $span): bool => $span['name'] === 'traced step'));
        self::assertCount(2, $servers, implode(', ', $this->collector->spanNames()));
        self::assertCount(2, $marked);
        self::assertCount(2, $traced);
        // also the request after the one that left a scope
        foreach ($servers as $i => $server) {
            $this->assertIsARoot($server);
            self::assertSame($server['spanId'], $marked[$i]['parentSpanId']);
            self::assertSame('SPAN_KIND_PRODUCER', $marked[$i]['kind']);
            self::assertSame($marked[$i]['spanId'], $traced[$i]['parentSpanId']);
            self::assertSame('SPAN_KIND_INTERNAL', $traced[$i]['kind']);
        }
        self::assertNotSame($servers[0]['traceId'], $servers[1]['traceId']);
        $failed = array_column($spans, null, 'name')['attribute work'];
        self::assertSame('the work failed', $failed['status']['message'] ?? null);
    }

    public static function failureProvider(): Generator
    {
        yield 'an exception that the application answers' => ['handled-failure'];
        yield 'an exception that leaves the kernel' => ['failure'];
    }

    #[DataProvider('failureProvider')]
    public function testARequestAfterAFailedOneStartsItsOwnTrace(string $route): void
    {
        $roadRunner = $this->roadRunner();

        $failed = $roadRunner->request('/' . $route, [
            'traceparent' => sprintf('00-%s-%s-01', self::SAMPLED_TRACE, self::CALLER_SPAN),
        ]);
        $this->waitForExports(1);
        self::assertSame(['work of ' . $route], array_slice($this->collector->spanNames(), 0, 1));
        $next = $roadRunner->request('/next');
        $this->waitForExports(2);

        self::assertSame([500, 200], [$failed['status'], $next['status']]);
        self::assertSame($next['body']['pid'], $roadRunner->request('/again')['body']['pid']);
        $spans = $this->collector->spans();
        $server = $spans[1];
        self::assertSame(self::base64(self::SAMPLED_TRACE), $server['traceId']);
        self::assertSame(self::base64(self::CALLER_SPAN), $server['parentSpanId']);
        self::assertSame('STATUS_CODE_ERROR', $server['status']['code'] ?? null);
        self::assertSame('controller failed', $server['events'][0]['exception.message'] ?? null);
        $after = $this->spansByName()['GET next'];
        $this->assertIsARoot($after);
        self::assertNotSame(self::base64(self::SAMPLED_TRACE), $after['traceId']);
    }

    public function testExportsARequestThatAFatalErrorEndsAndServesTheNextOne(): void
    {
        $roadRunner = $this->roadRunner();

        $failed = $roadRunner->request('/fatal');
        $this->waitForExports(1);
        $next = $roadRunner->request('/next');
        $this->waitForExports(2);

        self::assertSame([500, 200], [$failed['status'], $next['status']]);
        $spans = $this->collector->spans();
        self::assertSame('work of fatal', $spans[0]['name']);
        self::assertSame(
            ['message' => 'PHP fatal error E_ERROR', 'code' => 'STATUS_CODE_ERROR'],
            $this->statusInOrder($spans[1]['status']),
        );
        $this->assertIsARoot($this->spansByName()['GET next']);
    }

    public function testAFailureOfKernelTerminateIsLoggedAndTheRequestIsAnsweredOnce(): void
    {
        $roadRunner = $this->roadRunner();

        $first = $roadRunner->request('/terminate-failure');
        $next = $roadRunner->request('/next');
        $this->waitForExports(2);

        self::assertSame([200, 200], [$first['status'], $next['status']]);
        self::assertSame($first['body']['pid'], $next['body']['pid']);
        self::assertStringContainsString('terminate listener failed', $roadRunner->log());
        self::assertSame(
            ['work of terminate-failure', 'GET terminate-failure', 'work of next', 'GET next'],
            $this->collector->spanNames(),
        );
        $this->assertIsARoot($this->spansByName()['GET next']);
    }

    public function testExportsALongRequestOnlyWhenItEnds(): void
    {
        $roadRunner = $this->roadRunner();

        $response = $roadRunner->request('/long');
        $this->waitForExports(1);
        $roadRunner->stop();

        self::assertGreaterThan(5.0, $response['seconds']);
        self::assertSame(0, $response['body']['exportsDuringRequest']);
        self::assertSame(['/v1/traces'], $this->collector->requestPaths());
        self::assertSame(
            ['step' => 600, 'GET long' => 1],
            array_count_values($this->collector->spanNames()),
        );
    }

    public function testAStalledCollectorDelaysTwoRequestsByTheExportTimeoutAndNoMore(): void
    {
        // the timeout of the package
        $roadRunner = $this->roadRunner(['OTEL_EXPORTER_OTLP_TIMEOUT' => null]);
        $roadRunner->request('/warm-up');
        $this->waitForExports(1);
        $this->collector->stall();

        $stalled = $roadRunner->request('/stalled');
        $waiting = $roadRunner->request('/waiting');
        $following = 0.0;
        for ($i = 0; $i < 10; $i++) {
            $following += $roadRunner->request('/following')['seconds'];
        }

        // the response of a request does not wait for its export
        self::assertLessThan(0.19, $stalled['seconds']);
        // the next request waits until the export of the one before gives up
        self::assertGreaterThan(0.15, $waiting['seconds']);
        self::assertLessThan(1.5, $waiting['seconds']);
        // the export pauses, so no other request waits
        // without the pause, each of them would wait for an export
        self::assertLessThan(1.5, $following);
        self::assertSame(2, substr_count($roadRunner->log(), 'Export failure'), $roadRunner->log());
    }

    public function testExportsEveryRequestOfAWorkerThatIsReplaced(): void
    {
        $roadRunner = $this->roadRunner(pool: ['num_workers' => 1, 'max_jobs' => 1]);

        $first = $roadRunner->request('/first');
        $second = $roadRunner->request('/second');
        $this->waitForExports(2);

        self::assertNotSame($first['body']['pid'], $second['body']['pid']);
        self::assertSame(
            ['work of first', 'GET first', 'work of second', 'GET second'],
            $this->collector->spanNames(),
        );
    }

    public function testExportsTheRequestInProgressWhenRoadRunnerIsStopped(): void
    {
        $roadRunner = $this->roadRunner();
        $roadRunner->request('/first');
        $request = $roadRunner->send('/slow');
        // the worker has the request, and sleeps in its controller
        usleep(500_000);

        $exitCode = $roadRunner->stop();
        $response = $roadRunner->receive($request);

        self::assertSame(0, $exitCode, $roadRunner->log());
        self::assertSame(200, $response['status']);
        self::assertSame(['work of first', 'GET first', 'GET slow'], $this->collector->spanNames());
    }

    public static function runnerProvider(): Generator
    {
        yield 'on the PSR-7 worker' => ['psr7'];
        yield 'on the HTTP worker' => ['http-worker'];
    }

    #[DataProvider('runnerProvider')]
    public function testWorksWithAnyRunner(string $runner): void
    {
        $roadRunner = $this->roadRunner(['TEST_RUNNER' => $runner]);

        $roadRunner->request('/first', [
            'traceparent' => sprintf('00-%s-%s-01', self::SAMPLED_TRACE, self::CALLER_SPAN),
        ]);
        $this->waitForExports(1);
        $roadRunner->request('/second');
        $this->waitForExports(2);

        $spans = $this->spansByName();
        self::assertSame(self::base64(self::SAMPLED_TRACE), $spans['GET first']['traceId']);
        $this->assertIsARoot($spans['GET second']);
    }

    public function testAWorkerStartedAsAConsoleCommandHasASpanPerRequest(): void
    {
        $roadRunner = $this->roadRunner(worker: 'console');

        for ($i = 1; $i <= 13; $i++) {
            $roadRunner->request(
                match ($i) {
                    9 => '/handled-failure',
                    11 => '/failure',
                    default => '/request-' . $i,
                },
                match ($i) {
                    4 => ['traceparent' => sprintf('00-%s-%s-00', self::UNSAMPLED_TRACE, self::CALLER_SPAN)],
                    7 => ['traceparent' => sprintf('00-%s-%s-01', self::SAMPLED_TRACE, self::CALLER_SPAN)],
                    default => [],
                },
            );
        }
        $this->waitForExports(13);
        $roadRunner->stop();

        $servers = array_values(array_filter(
            $this->collector->spans(),
            static fn(array $span): bool => $span['kind'] === 'SPAN_KIND_SERVER',
        ));
        self::assertCount(13, $servers, implode(', ', $this->collector->spanNames()));
        self::assertNotContains('app:rr-worker', $this->collector->spanNames());
        // no request is a child of anything but the caller it names
        self::assertSame(
            [4 => self::base64(self::CALLER_SPAN), 7 => self::base64(self::CALLER_SPAN)],
            array_filter(array_combine(range(1, 13), array_column($servers, 'parentSpanId'))),
        );
    }

    public function testARunnerThatExportsItselfSendsEachRequestOnce(): void
    {
        $roadRunner = $this->roadRunner(['TEST_RUNNER' => 'flushing']);

        $roadRunner->request('/first');
        $roadRunner->request('/second');
        $roadRunner->request('/third');
        $this->waitForExports(3);
        $roadRunner->stop();

        self::assertCount(3, $this->collector->requestPaths());
        self::assertCount(6, $this->collector->spans());
    }

    public static function switchedOffProvider(): Generator
    {
        yield 'the SDK is disabled' => [['OTEL_SDK_DISABLED' => 'true']];
        yield 'the SDK is not turned on' => [['OTEL_PHP_AUTOLOAD_ENABLED' => 'false']];
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('switchedOffProvider')]
    public function testScopesDoNotPileUpWithoutAnSdk(array $environment): void
    {
        $roadRunner = $this->roadRunner($environment);

        $scopes = [];
        for ($i = 0; $i < 4; $i++) {
            $scopes[] = $roadRunner->request('/scopes')['body']['scopes'];
        }
        $roadRunner->stop();

        // the one of the request itself
        self::assertSame([1, 1, 1, 1], $scopes);
        self::assertSame([], $this->collector->requestPaths());
    }

    public static function stopProvider(): Generator
    {
        $supervised = static fn(array $supervisor): array => [
            'num_workers' => 1,
            'supervisor' => $supervisor + ['watch_tick' => '1s'],
        ];

        yield 'max_jobs' => [['num_workers' => 1, 'max_jobs' => 1], null];
        yield 'ttl' => [$supervised(['ttl' => '1s']), null];
        yield 'idle_ttl' => [$supervised(['idle_ttl' => '1s']), null];
        yield 'max_worker_memory' => [$supervised(['max_worker_memory' => 5]), null];
        yield 'exec_ttl that passes after the response' => [$supervised(['exec_ttl' => '1s']), null];
        yield 'SIGTERM during the work after the response' => [['num_workers' => 1], 0];
        yield 'SIGTERM while the worker waits' => [['num_workers' => 1], 3];
    }

    /**
     * @param array<string, mixed> $pool
     * @param int|null $signalAfter seconds after the response, null leaves the stop to the pool
     */
    #[DataProvider('stopProvider')]
    public function testExportsTheLastRequestOfAWorkerBeforeTheWorkerEnds(array $pool, ?int $signalAfter): void
    {
        $roadRunner = $this->roadRunner(pool: $pool);

        // the work after the response takes 2 s
        $response = $roadRunner->request('/slow-terminate');
        if ($signalAfter !== null) {
            sleep($signalAfter);
            $roadRunner->terminate();
        } else {
            sleep(5);
        }
        $roadRunner->stop();

        self::assertSame(200, $response['status']);
        self::assertIsInt($response['body']['pid']);
        $ended = $this->collector->directory() . '.ended-' . $response['body']['pid'];
        self::assertFileExists($ended, $roadRunner->log());
        self::assertSame(['work of slow-terminate', 'GET slow-terminate'], $this->collector->spanNames());
        // the collector names a request after the time it received it
        $received = (int) basename((string) (glob($this->collector->directory() . '/*') ?: [''])[0]);
        self::assertLessThan((int) file_get_contents($ended), $received, 'Exported only when the worker ended');
    }

    /**
     * @param array<string, string|null> $environment null removes a setting
     * @param array<string, mixed> $pool
     * @param 'app'|'console' $worker
     */
    private function roadRunner(
        array $environment = [],
        array $pool = ['num_workers' => 1],
        string $worker = 'app',
    ): RoadRunner {
        return new RoadRunner(
            array_filter(
                $environment + [
                    'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
                    'OTEL_EXPORTER_OTLP_ENDPOINT' => $this->collector->url(),
                    // a slow test machine must not start the pause of the export
                    'OTEL_EXPORTER_OTLP_TIMEOUT' => '5000',
                    'COLLECTOR_DIRECTORY' => $this->collector->directory(),
                ],
                static fn(?string $value): bool => $value !== null,
            ),
            $pool,
            $worker,
        );
    }

    private function waitForExports(int $count): void
    {
        for ($attempt = 0; $attempt < 500 && count($this->collector->requestPaths()) < $count; $attempt++) {
            usleep(10_000);
        }
        // the collector may still be writing the last one
        usleep(50_000);
        self::assertCount($count, $this->collector->requestPaths());
    }

    /**
     * @return array<string, array{
     *     name: string,
     *     traceId: string,
     *     spanId: string,
     *     parentSpanId: string,
     * }>
     */
    private function spansByName(): array
    {
        return array_column($this->collector->spans(), null, 'name');
    }

    /**
     * @param array{parentSpanId: string} $span
     */
    private function assertIsARoot(array $span): void
    {
        self::assertSame('', $span['parentSpanId']);
    }

    /**
     * @param array{code?: string, message?: string} $status
     * @return array<string, string>
     */
    private function statusInOrder(array $status): array
    {
        krsort($status);

        return $status;
    }

    private static function base64(string $hex): string
    {
        return base64_encode((string) hex2bin($hex));
    }
}

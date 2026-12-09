<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Generator;
use GuzzleHttp\Client;
use GuzzleHttp\Promise\Utils;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use Keboola\OpenTelemetryBundle\Tests\Support\StalledServer;
use PHPUnit\Framework\Attributes\DataProvider;
use Psr\Http\Message\ResponseInterface;

/**
 * The requests of FrankenPHP run in threads of one process.
 */
class FrankenPhpThreadsTest extends WebServerTestCase
{
    private const THREADS = 8;

    public static function tracedRequestProvider(): Generator
    {
        yield 'a span of the code' => ['/request-%d', 'GET /request-%d', 'work'];
        yield '#[WithSpan]' => ['/with-span?request=%d', 'GET /with-span', 'attribute work'];
    }

    /**
     * @param string $path of each request, with its number
     * @param string $server the name of the span of the request, with its number where the path holds it
     * @param string $work the name of the span inside it
     */
    #[DataProvider('tracedRequestProvider')]
    public function testRequestsAtTheSameTimeKeepTheirOwnSpans(string $path, string $server, string $work): void
    {
        $collector = new Collector();
        $frankenPhp = new FrankenPhpServer(self::tracing($collector->url()) + [
            // the collector of the test takes one request at a time, so exports wait for it
            'OTEL_EXPORTER_OTLP_TIMEOUT' => '10000',
        ], threads: self::THREADS);
        $traceIds = [];
        for ($i = 0; $i < 100; $i++) {
            $traceIds[sprintf($path, $i)] = bin2hex(random_bytes(16));
        }

        $threads = [];
        foreach (array_chunk($traceIds, 20, true) as $chunk) {
            foreach ($this->getAtTheSameTime($frankenPhp, $chunk) as $response) {
                $threads[] = $response['thread'];
            }
        }

        self::assertGreaterThan(1, count(array_unique($threads)));
        $this->waitForExports($collector, 100);
        $spans = $collector->spans();
        self::assertCount(200, $spans);
        $number = 0;
        foreach ($traceIds as $traceId) {
            $trace = base64_encode((string) hex2bin($traceId));
            $ofTrace = array_column(
                array_filter($spans, static fn(array $span): bool => $span['traceId'] === $trace),
                null,
                'name',
            );
            $names = [sprintf($server, $number++), $work];
            self::assertEqualsCanonicalizing($names, array_keys($ofTrace));
            self::assertSame($ofTrace[$names[0]]['spanId'], $ofTrace[$work]['parentSpanId']);
        }
    }

    public function testThePauseOfTheExportIsSharedByThreadsAndOneRequestTriesAgainAfterIt(): void
    {
        $collector = new StalledServer();
        $server = new FrankenPhpServer(self::tracing($collector->url()), threads: self::THREADS);

        $first = $this->get($server, '/plain.php');
        self::assertTrue($first['json']['apcu'], $server->log());
        self::assertGreaterThanOrEqual(0.2, $first['seconds']);
        $this->get($server, '/plain.php');
        self::assertSame(2, $collector->countConnections());

        $threads = $this->requestThreads($server);

        self::assertGreaterThan(1, count(array_unique($threads)));
        self::assertSame(0, $collector->countConnections());

        sleep(31);
        $this->requestThreads($server);

        self::assertSame(1, $collector->countConnections());
    }

    /**
     * Requests that are all in progress at one time, so each needs a thread of its own.
     *
     * @return list<int>
     */
    private function requestThreads(FrankenPhpServer $server): array
    {
        $paths = [];
        for ($i = 0; $i < self::THREADS; $i++) {
            $paths['/plain.php?sleep_ms=300&request=' . $i] = null;
        }

        return array_column($this->getAtTheSameTime($server, $paths), 'thread');
    }

    /**
     * @param array<string, string|null> $paths the trace id that the caller sends for each path
     * @return list<array{thread: int}>
     */
    private function getAtTheSameTime(FrankenPhpServer $server, array $paths): array
    {
        $client = new Client(['timeout' => 60]);
        $promises = [];
        foreach ($paths as $path => $traceId) {
            $headers = $traceId === null ? [] : ['traceparent' => sprintf('00-%s-b7ad6b7169203331-01', $traceId)];
            $promises[] = $client->getAsync($server->url($path), ['headers' => $headers]);
        }

        $responses = [];
        foreach (Utils::unwrap($promises) as $response) {
            self::assertInstanceOf(ResponseInterface::class, $response);
            $json = json_decode((string) $response->getBody(), true);
            self::assertIsArray($json, $server->log());
            self::assertIsInt($json['thread'], $server->log());
            $responses[] = ['thread' => $json['thread']];
        }

        return $responses;
    }
}

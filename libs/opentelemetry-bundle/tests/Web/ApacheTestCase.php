<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Generator;
use GuzzleHttp\Client;
use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use PHPUnit\Framework\TestCase;

abstract class ApacheTestCase extends TestCase
{
    public static function sapiProvider(): Generator
    {
        yield 'mod_php' => [ApacheServer::MOD_PHP];
        yield 'PHP-FPM' => [ApacheServer::FPM];
    }

    /**
     * @return array<string, string> the environment of a deployment with tracing on
     */
    protected static function tracing(string $collectorUrl): array
    {
        return [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collectorUrl,
        ];
    }

    /**
     * @param array<string, string> $headers
     * @return array{status: int, body: string, json: array<mixed>, seconds: float}
     */
    protected function get(ApacheServer $server, string $path, array $headers = []): array
    {
        $start = hrtime(true);
        $response = (new Client(['http_errors' => false, 'timeout' => 20]))
            ->get($server->url($path), ['headers' => $headers]);
        $body = (string) $response->getBody();
        $json = json_decode($body, true);

        return [
            'status' => $response->getStatusCode(),
            'body' => $body,
            'json' => is_array($json) ? $json : [],
            'seconds' => (hrtime(true) - $start) / 1_000_000_000,
        ];
    }

    /**
     * The export runs when the response may have reached the client already.
     */
    protected function waitForExports(Collector $collector, int $count): void
    {
        for ($attempt = 0; $attempt < 500 && count($collector->requestPaths()) < $count; $attempt++) {
            usleep(10_000);
        }
        // time for an export that should not happen
        usleep(100_000);

        self::assertCount($count, $collector->requestPaths());
    }
}

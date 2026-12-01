<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Generator;
use GuzzleHttp\Client;
use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpWebServer;
use PHPUnit\Framework\TestCase;

abstract class WebServerTestCase extends TestCase
{
    public static function sapiProvider(): Generator
    {
        yield from self::apacheProvider();
        yield 'FrankenPHP' => [FrankenPhpServer::SAPI];
    }

    public static function apacheProvider(): Generator
    {
        yield 'mod_php' => [ApacheServer::MOD_PHP];
        yield 'PHP-FPM' => [ApacheServer::FPM];
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     * @param array<string, string> $environment
     * @param list<string> $iniSettings `name=value`
     * @param int $processes the PHP processes, or threads of FrankenPHP, that serve requests
     * @param string $script the script of tests/Support/web that gets the requests for paths that are no file
     */
    protected static function server(
        string $sapi,
        array $environment,
        array $iniSettings = [],
        int $processes = 2,
        string $script = 'app.php',
    ): PhpWebServer {
        if ($sapi === FrankenPhpServer::SAPI) {
            return new FrankenPhpServer($environment, $iniSettings, threads: $processes, script: $script);
        }

        return new ApacheServer($sapi, $environment, $iniSettings, processes: $processes, script: $script);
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
    protected function get(PhpWebServer $server, string $path, array $headers = []): array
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

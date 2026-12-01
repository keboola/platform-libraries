<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Generator;
use GuzzleHttp\Client;
use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use Keboola\OpenTelemetryBundle\Tests\Support\StalledServer;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * Whether the client waits for the export. A long export timeout makes the difference visible.
 */
class ResponseTimeTest extends WebServerTestCase
{
    public static function responseProvider(): Generator
    {
        yield 'mod_php, Symfony response' => [ApacheServer::MOD_PHP, '/ok', true];
        yield 'mod_php, Symfony response with Content-Length' => [ApacheServer::MOD_PHP, '/ok?content-length=1', false];
        yield 'mod_php, plain script' => [ApacheServer::MOD_PHP, '/plain.php', true];
        yield 'PHP-FPM, Symfony response' => [ApacheServer::FPM, '/ok', false];
        yield 'PHP-FPM, plain script' => [ApacheServer::FPM, '/plain.php', true];
        yield 'FrankenPHP, Symfony response' => [FrankenPhpServer::SAPI, '/ok', false];
        yield 'FrankenPHP, Symfony response with Content-Length' => [
            FrankenPhpServer::SAPI,
            '/ok?content-length=1',
            false,
        ];
        yield 'FrankenPHP, plain script' => [FrankenPhpServer::SAPI, '/plain.php', true];
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('responseProvider')]
    public function testTheClientWaitsForTheExportUnlessTheResponseIsComplete(
        string $sapi,
        string $path,
        bool $waits,
    ): void {
        $collector = new StalledServer();
        $server = self::server($sapi, self::tracing($collector->url()) + [
            'OTEL_EXPORTER_OTLP_TIMEOUT' => '1500',
        ]);

        $response = $this->get($server, $path);

        self::assertSame(200, $response['status'], $response['body'] . $server->log());
        if ($waits) {
            self::assertGreaterThanOrEqual(1.5, $response['seconds']);
        } else {
            self::assertLessThan(1.0, $response['seconds']);
        }
        // the export runs in both cases
        usleep(2_000_000);
        self::assertSame(1, $collector->countConnections());
    }

    public static function compressionProvider(): Generator
    {
        yield 'Symfony response' => ['/ok', false];
        yield 'Symfony response with Content-Length' => ['/ok?content-length=1', false];
        yield 'plain script' => ['/plain.php', true];
    }

    #[DataProvider('compressionProvider')]
    public function testCompressionOfFrankenPhpDoesNotChangeWhetherTheClientWaits(string $path, bool $waits): void
    {
        $collector = new StalledServer();
        $server = new FrankenPhpServer(self::tracing($collector->url()) + [
            'OTEL_EXPORTER_OTLP_TIMEOUT' => '1500',
        ], compress: true);

        $start = hrtime(true);
        $response = (new Client(['timeout' => 20, 'decode_content' => false]))
            ->get($server->url($path), ['headers' => ['Accept-Encoding' => 'gzip']]);
        $body = (string) $response->getBody();
        $seconds = (hrtime(true) - $start) / 1_000_000_000;

        self::assertSame('gzip', $response->getHeaderLine('Content-Encoding'), $body . $server->log());
        self::assertIsArray(json_decode((string) gzdecode($body), true));
        if ($waits) {
            self::assertGreaterThanOrEqual(1.5, $seconds);
        } else {
            self::assertLessThan(1.0, $seconds);
        }
    }

    public function testTheThreadOfFrankenPhpTakesItsNextRequestOnlyAfterTheExport(): void
    {
        $collector = new StalledServer();
        $server = new FrankenPhpServer(self::tracing($collector->url()) + [
            'OTEL_EXPORTER_OTLP_TIMEOUT' => '1500',
        ], threads: 1);

        $first = $this->get($server, '/ok');
        $second = $this->get($server, '/ok');

        self::assertLessThan(1.0, $first['seconds'], $server->log());
        self::assertGreaterThanOrEqual(1.0, $second['seconds'], $server->log());
    }
}

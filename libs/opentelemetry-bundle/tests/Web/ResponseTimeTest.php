<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\StalledServer;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * Whether the client waits for the export. A long export timeout makes the difference visible.
 */
class ResponseTimeTest extends ApacheTestCase
{
    public static function responseProvider(): Generator
    {
        yield 'mod_php, Symfony response' => [ApacheServer::MOD_PHP, '/ok', true];
        yield 'mod_php, Symfony response with Content-Length' => [ApacheServer::MOD_PHP, '/ok?content-length=1', false];
        yield 'mod_php, plain script' => [ApacheServer::MOD_PHP, '/plain.php', true];
        yield 'PHP-FPM, Symfony response' => [ApacheServer::FPM, '/ok', false];
        yield 'PHP-FPM, plain script' => [ApacheServer::FPM, '/plain.php', true];
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM $sapi
     */
    #[DataProvider('responseProvider')]
    public function testTheClientWaitsForTheExportUnlessTheResponseIsComplete(
        string $sapi,
        string $path,
        bool $waits,
    ): void {
        $collector = new StalledServer();
        $server = new ApacheServer($sapi, self::tracing($collector->url()) + [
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
}

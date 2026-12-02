<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * A server that is stopped during a request. The official Docker images name the graceful signal as their stop
 * signal.
 */
class ServerStopTest extends WebServerTestCase
{
    private const SIGINT = 2;
    private const SIGQUIT = 3;
    private const SIGTERM = 15;
    private const SIGWINCH = 28;

    public static function stopProvider(): Generator
    {
        yield 'mod_php, graceful stop' => [ApacheServer::MOD_PHP, self::SIGWINCH, 0, true];
        yield 'mod_php, SIGTERM' => [ApacheServer::MOD_PHP, self::SIGTERM, 0, false];
        yield 'PHP-FPM, graceful stop with process_control_timeout' => [ApacheServer::FPM, self::SIGQUIT, 10, true];
        yield 'PHP-FPM, graceful stop without it' => [ApacheServer::FPM, self::SIGQUIT, 0, false];
        yield 'PHP-FPM, SIGTERM' => [ApacheServer::FPM, self::SIGTERM, 0, false];
        yield 'FrankenPHP, SIGTERM' => [FrankenPhpServer::SAPI, self::SIGTERM, 0, true];
        yield 'FrankenPHP, SIGINT' => [FrankenPhpServer::SAPI, self::SIGINT, 0, true];
        yield 'FrankenPHP, SIGQUIT' => [FrankenPhpServer::SAPI, self::SIGQUIT, 0, false];
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('stopProvider')]
    public function testOnlyAGracefulStopExportsTheRequestInProgress(
        string $sapi,
        int $signal,
        int $fpmStopSeconds,
        bool $exports,
    ): void {
        $collector = new Collector();
        $server = $sapi === FrankenPhpServer::SAPI
            ? new FrankenPhpServer(self::tracing($collector->url()))
            : new ApacheServer($sapi, self::tracing($collector->url()), fpmStopSeconds: $fpmStopSeconds);
        $connection = stream_socket_client('tcp://' . $server->address());
        self::assertNotFalse($connection);
        fwrite($connection, "GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        for ($attempt = 0; $attempt < 500 && !file_exists($server->markerFile()); $attempt++) {
            usleep(10_000);
        }
        self::assertFileExists($server->markerFile(), $server->log());

        $server->signalPhpServer($signal);
        stream_set_timeout($connection, 10);
        $response = (string) stream_get_contents($connection);
        fclose($connection);

        if ($exports) {
            self::assertStringStartsWith('HTTP/1.1 200', $response, $server->log());
            $this->waitForExports($collector, 1);
            $names = $collector->spanNames();
            sort($names);
            self::assertSame(['GET /slow', 'work'], $names);
        } else {
            self::assertStringNotContainsString('HTTP/1.1 200', $response);
            sleep(2);
            $this->waitForExports($collector, 0);
        }
    }
}

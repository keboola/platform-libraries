<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpWebServer;
use Keboola\OpenTelemetryBundle\Tests\Support\StalledServer;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * The requests run a script without a framework: its response ends only after the export, under every server, so
 * the time of a request shows whether it waited for the collector.
 */
class CollectorOutageTest extends WebServerTestCase
{
    /** The export timeout, and far less than the 10 s that the SDK would wait. */
    private const TIMEOUT_SECONDS = 0.2;
    private const BOUND_SECONDS = 1.0;

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM $sapi
     */
    #[DataProvider('apacheProvider')]
    public function testWithApcuTwoRequestsWaitForAStalledCollectorAndTheOtherProcessesSkipIt(string $sapi): void
    {
        $collector = new StalledServer();
        $server = $this->serverWithANewProcessPerRequest($sapi, $collector->url());

        $first = $this->get($server, '/plain.php');
        self::assertTrue($first['json']['apcu'], $server->log());
        self::assertGreaterThanOrEqual(self::TIMEOUT_SECONDS, $first['seconds']);
        self::assertLessThan(self::BOUND_SECONDS, $first['seconds']);

        self::assertIsInt($first['json']['pid']);
        $processes = [$first['json']['pid']];
        for ($i = 0; $i < 5; $i++) {
            $response = $this->get($server, '/plain.php');
            self::assertLessThan(self::BOUND_SECONDS, $response['seconds']);
            self::assertIsInt($response['json']['pid']);
            $processes[] = $response['json']['pid'];
        }
        self::assertCount(6, array_unique($processes));
        self::assertSame(2, $collector->countConnections());
    }

    public function testOneRequestTriesTheCollectorAgainAfterThePause(): void
    {
        $collector = new StalledServer();
        $server = $this->serverWithANewProcessPerRequest(ApacheServer::MOD_PHP, $collector->url());

        $this->get($server, '/plain.php');
        $this->get($server, '/plain.php');
        self::assertSame(2, $collector->countConnections());

        sleep(31);
        $this->get($server, '/plain.php');
        $this->get($server, '/plain.php');

        self::assertSame(1, $collector->countConnections());
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testWithoutApcuEveryRequestWaitsForAStalledCollectorUpToTheTimeout(string $sapi): void
    {
        $collector = new StalledServer();
        // one process, which does not remember the failure of its previous request either
        $server = self::server($sapi, self::tracing($collector->url()), ['apc.enabled=0'], processes: 1);

        for ($i = 0; $i < 3; $i++) {
            $response = $this->get($server, '/plain.php');

            self::assertSame(200, $response['status'], $response['body'] . $server->log());
            self::assertFalse($response['json']['apcu']);
            self::assertGreaterThanOrEqual(self::TIMEOUT_SECONDS, $response['seconds']);
            self::assertLessThan(self::BOUND_SECONDS, $response['seconds']);
        }

        self::assertSame(3, $collector->countConnections());
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testASlowCollectorIsGivenUpOnAndPausedLikeAStalledOne(string $sapi): void
    {
        $collector = new Collector();
        $collector->stall();
        $server = $this->serverWithANewProcessPerRequest($sapi, $collector->url());

        $first = $this->get($server, '/plain.php');
        $second = $this->get($server, '/plain.php');
        $this->get($server, '/plain.php');

        self::assertSame(200, $first['status'], $first['body'] . $server->log());
        self::assertGreaterThanOrEqual(self::TIMEOUT_SECONDS, $first['seconds']);
        self::assertLessThan(self::BOUND_SECONDS, $first['seconds']);
        self::assertLessThan(self::BOUND_SECONDS, $second['seconds']);
        // the collector answers one request at a time, so wait for it before counting
        sleep(5);
        self::assertCount(2, $collector->requestPaths());
        self::assertStringContainsString('Operation timed out after 20', $server->log());
    }

    /**
     * FrankenPHP has no process per request. Every request of its threads starts a new script all the same.
     *
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    private function serverWithANewProcessPerRequest(string $sapi, string $collectorUrl): PhpWebServer
    {
        if ($sapi === FrankenPhpServer::SAPI) {
            return new FrankenPhpServer(self::tracing($collectorUrl), threads: 10);
        }

        // enough of them that no request waits for Apache to start one
        return new ApacheServer($sapi, self::tracing($collectorUrl), processes: 10, newProcessPerRequest: true);
    }
}

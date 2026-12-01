<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use GuzzleHttp\Client;
use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryRunTestCase;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpWebServer;
use PHPUnit\Framework\Attributes\DataProviderExternal;

/**
 * A request of an application behind Apache, with mod_php and with PHP-FPM, and behind FrankenPHP.
 */
class CanaryTest extends CanaryRunTestCase
{
    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProviderExternal(WebServerTestCase::class, 'sapiProvider')]
    public function testNoSecretOfARequestIsExported(string $sapi): void
    {
        $request = $this->incomingRequest();
        $server = self::canaryServer(
            $sapi,
            $this->scenarioEnvironment() + $this->telemetryEnvironment(),
            // the default of PHP without a php.ini: the query of a request is then in argv, which the SDK reads
            iniSettings: ['register_argc_argv=1'],
            script: 'canary.php',
        );

        $response = (new Client(['http_errors' => false, 'timeout' => 60]))
            ->get($server->url($request['path']), ['headers' => $request['headers']]);
        // the export runs when the response may have reached the client already
        for ($attempt = 0; $attempt < 1000 && !in_array('GET canary', $this->exportedSpanNames(), true); $attempt++) {
            usleep(10_000);
        }
        $this->collectLog($server->log());

        self::assertSame(500, $response->getStatusCode(), $server->log());
        $this->assertOnlyKnownLeaks($this->incomingKnownLeaks());
        $this->assertRequestWasRecorded();
        $this->assertScenarioWasRecorded('GET canary');
        self::assertArrayNotHasKey('process.command', $this->spans()[0]['resource']);
        $this->assertLogRecordHasTheIdsOfItsSpan($server->log());
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     * @param array<string, string> $environment
     * @param list<string> $iniSettings
     */
    private static function canaryServer(
        string $sapi,
        array $environment,
        array $iniSettings,
        string $script,
    ): PhpWebServer {
        if ($sapi === FrankenPhpServer::SAPI) {
            return new FrankenPhpServer($environment, $iniSettings, script: $script);
        }

        return new ApacheServer($sapi, $environment, $iniSettings, script: $script);
    }
}

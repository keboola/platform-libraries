<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use GuzzleHttp\Client;
use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryRunTestCase;
use PHPUnit\Framework\Attributes\DataProviderExternal;

/**
 * A request of an application behind Apache, with mod_php and with PHP-FPM.
 */
class CanaryTest extends CanaryRunTestCase
{
    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM $sapi
     */
    #[DataProviderExternal(ApacheTestCase::class, 'sapiProvider')]
    public function testNoSecretOfARequestIsExported(string $sapi): void
    {
        $request = $this->incomingRequest();
        $server = new ApacheServer(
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
}

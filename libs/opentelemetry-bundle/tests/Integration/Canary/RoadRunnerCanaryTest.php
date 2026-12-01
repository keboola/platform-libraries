<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\Canary;

use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryRunTestCase;
use Keboola\OpenTelemetryBundle\Tests\Support\RoadRunner;

/**
 * A request of an application that a RoadRunner worker serves.
 */
class RoadRunnerCanaryTest extends CanaryRunTestCase
{
    public function testNoSecretOfARequestIsExported(): void
    {
        $request = $this->incomingRequest();
        $roadRunner = new RoadRunner(
            $this->scenarioEnvironment() + $this->telemetryEnvironment(),
            worker: 'canary',
        );

        $response = $roadRunner->request($request['path'], $request['headers']);
        $roadRunner->stop();
        $this->collectLog($roadRunner->log());

        self::assertSame(500, $response['status'], $roadRunner->log());
        $this->assertOnlyKnownLeaks($this->incomingKnownLeaks());
        $this->assertRequestWasRecorded();
        $this->assertScenarioWasRecorded('GET canary');
        $this->assertLogRecordHasTheIdsOfItsSpan($roadRunner->log());
    }
}

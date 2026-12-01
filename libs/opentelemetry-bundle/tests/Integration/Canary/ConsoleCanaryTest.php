<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\Canary;

use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryRunTestCase;

/**
 * A Symfony console command that fails.
 */
class ConsoleCanaryTest extends CanaryRunTestCase
{
    public function testNoSecretOfACommandIsExported(): void
    {
        $this->plant('argument');

        $run = $this->runPhp(
            [
                dirname(__DIR__, 2) . '/Support/app/canary.php',
                'app:canary',
                '--password=' . $this->planted('argument'),
            ],
            $this->scenarioEnvironment(),
        );

        self::assertSame(1, $run->exitCode, $run->errorOutput);
        $this->assertOnlyKnownLeaks();
        $this->assertScenarioWasRecorded('app:canary');
        $this->assertLogRecordHasTheIdsOfItsSpan($run->errorOutput);
    }
}

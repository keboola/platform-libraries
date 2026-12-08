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

    /**
     * The span of a run without a command holds the text of the exception that the application rendered, which can
     * hold what a person typed in the place of the command name, such as a token.
     */
    public function testNoSecretOfARunWithoutACommandIsExported(): void
    {
        $name = sprintf(
            'kbc_sapi_%s 578-67319-%s 67319-%s',
            $this->planted('exception.token'),
            $this->planted('exception.classic'),
            $this->planted('exception.manage'),
        );

        $run = $this->runPhp([dirname(__DIR__, 2) . '/Support/app/canary.php', $name], $this->scenarioEnvironment());

        self::assertSame(1, $run->exitCode, $run->errorOutput);
        // the resource is the only other place that this run exports
        $this->assertNoCanaryExported([
            'resource.plain' => 'record 0027: secrets other than tokens in resource attributes',
            'resource.name.classic' => 'record 0042: a classic or Manage token in a resource key that holds a name',
            'resource.name.manage' => 'record 0042: a classic or Manage token in a resource key that holds a name',
        ]);
        $spans = array_column($this->spans(), null, 'name');
        self::assertSame('STATUS_CODE_ERROR', $spans['console']['status']['code'] ?? null);
        self::assertStringContainsString('Command "[redacted]', $spans['console']['status']['message'] ?? '');
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration\Canary;

use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryMessage;
use Keboola\OpenTelemetryBundle\Tests\Support\Canary\CanaryRunTestCase;

/**
 * A message whose handler fails, in a messenger:consume worker, and once more from the failure transport.
 */
class MessengerCanaryTest extends CanaryRunTestCase
{
    public function testNoSecretOfAMessageIsExported(): void
    {
        $this->plant('message.header', 'message.body');
        $traceState = $this->traceState();
        $environment = $this->scenarioEnvironment() + ['CANARY_TRACE_STATE' => $traceState];
        $script = dirname(__DIR__, 2) . '/Support/app/canary.php';

        $producer = $this->runPhp([$script, 'produce'], $environment);
        $consumer = $this->runPhp(
            [$script, 'messenger:consume', 'async', 'failed', '--limit=2', '--time-limit=30', '--sleep=0.01'],
            $environment,
        );

        self::assertSame([0, 0], [$producer->exitCode, $consumer->exitCode], $consumer->errorOutput);
        $this->assertOnlyKnownLeaks(['tracestate' => 'record 0027: a plain value in the trace state']);
        $consume = 'CONSUME ' . CanaryMessage::class;
        $consumed = array_values(array_filter(
            $this->spans(),
            static fn(array $span): bool => $span['name'] === $consume,
        ));
        self::assertCount(2, $consumed, $consumer->errorOutput);
        // the consumer continues the trace of the sender
        self::assertSame($this->exportedTraceState(), $consumed[0]['traceState']);
        $this->assertScenarioWasRecorded($consume, runs: 2);
        $this->assertLogRecordHasTheIdsOfItsSpan($consumer->errorOutput);
    }
}

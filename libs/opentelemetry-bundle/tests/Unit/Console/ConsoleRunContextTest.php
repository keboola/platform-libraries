<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Generator;
use Keboola\OpenTelemetryBundle\Console\ConsoleRunSpan;
use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\MarkedCommand;
use Keboola\OpenTelemetryBundle\Tests\Support\RecordsGlobalSpans;
use OpenTelemetry\API\Globals;
use OpenTelemetry\Context\Context;
use PHPUnit\Framework\Attributes\After;
use PHPUnit\Framework\Attributes\Before;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\NullOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;

/**
 * What a run of an application leaves in the context of the process: nothing.
 */
class ConsoleRunContextTest extends TestCase
{
    use RecordsGlobalSpans;

    #[Before]
    #[After]
    protected function resetRuns(): void
    {
        ConsoleRunSpan::reset();
        DroppedTraces::reset();
    }

    public static function runProvider(): Generator
    {
        yield 'a bare application' => [false, 'app:ok'];
        yield 'a bare application, failing command' => [false, 'app:fail'];
        yield 'a bare application, throwing command' => [false, 'app:throw'];
        yield 'a traced command' => [true, 'app:ok'];
        yield 'an untraced command' => [true, 'app:marked'];
        yield 'an untraced command that runs a command' => [true, 'app:nest'];
        yield 'an unknown command' => [true, 'app:unknown'];
    }

    #[DataProvider('runProvider')]
    public function testLeavesTheContextAsItWasBefore(bool $hasTracer, string $command): void
    {
        $application = $this->application($hasTracer);

        $application->run(new ArrayInput(['command' => $command]), new NullOutput());

        self::assertSame($this->recorderScope, Context::storage()->scope());
    }

    private function application(bool $hasTracer): Application
    {
        $application = new Application();
        $application->setAutoExit(false);
        $dispatcher = new EventDispatcher();
        if ($hasTracer) {
            $dispatcher->addSubscriber(new ConsoleTracer(Globals::tracerProvider()));
        }
        $application->setDispatcher($dispatcher);
        $ok = new Command('app:ok');
        $ok->setCode(static fn(): int => 0);
        $fail = new Command('app:fail');
        $fail->setCode(static fn(): int => 3);
        $throw = new Command('app:throw');
        $throw->setCode(static fn(): int => throw new RuntimeException('boom'));
        $nest = new MarkedCommand('app:nest');
        $nest->setCode(static function () use ($application): int {
            $application->run(new ArrayInput(['command' => 'app:ok']), new NullOutput());

            return 0;
        });
        $application->addCommands([$ok, $fail, $throw, new MarkedCommand('app:marked'), $nest]);

        return $application;
    }
}

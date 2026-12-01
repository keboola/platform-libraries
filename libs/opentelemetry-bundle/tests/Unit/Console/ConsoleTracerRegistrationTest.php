<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\Filesystem\Filesystem;

class ConsoleTracerRegistrationTest extends TestCase
{
    use SetsEnvironment;

    private string $workDir;
    private SpanRecorder $recorder;
    private ScopeInterface $scope;

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-console-', true);
        (new Filesystem())->mkdir($this->workDir);
        $this->recorder = new SpanRecorder();
        $this->scope = Configurator::create()->withTracerProvider($this->recorder->tracerProvider())->activate();
    }

    protected function tearDown(): void
    {
        $this->scope->detach();
        (new Filesystem())->remove($this->workDir);

        parent::tearDown();
    }

    public static function switchProvider(): Generator
    {
        yield 'nothing set' => [null, ['app:report', 'messenger:consume']];
        yield 'switched off' => ['off', []];
    }

    /**
     * @param list<string> $traced
     */
    #[DataProvider('switchProvider')]
    public function testTracesTheCommandsOfAnApplication(?string $switch, array $traced): void
    {
        $kernel = new ConsoleTestKernel(['app_name' => 'my-app'], $this->workDir);
        $kernel->boot();
        // after the container is built, which therefore cannot hold the value
        if ($switch !== null) {
            $this->setEnvironment('KBC_OTEL_TRACE_CLI', $switch);
        }
        $dispatcher = $kernel->getContainer()->get('event_dispatcher');
        self::assertInstanceOf(EventDispatcher::class, $dispatcher);
        $application = new Application();
        $application->setDispatcher($dispatcher);
        $application->setAutoExit(false);
        $application->setSignalsToDispatchEvent();

        foreach (['app:report', 'messenger:consume'] as $name) {
            $command = new Command($name);
            $command->setCode(static fn(): int => 0);
            $application->addCommands([$command]);
            $application->run(new ArrayInput(['command' => $name]), new BufferedOutput());
        }

        self::assertSame(
            $traced,
            array_map(static fn(ImmutableSpan $span) => $span->getName(), $this->recorder->finishedSpans()),
        );
        $kernel->shutdown();
    }
}

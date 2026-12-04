<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Tests\Support\Console\LazyCommandKernel;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use PHPUnit\Framework\TestCase;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Component\Console\Command\LazyCommand;
use Symfony\Component\Console\CommandLoader\CommandLoaderInterface;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\Filesystem\Filesystem;

/**
 * Symfony runs the command behind a lazy one, so the tracer sees the class that has the attribute.
 */
class ConsoleTracerLazyCommandTest extends TestCase
{
    private string $workDir;
    private SpanRecorder $recorder;
    private ScopeInterface $scope;

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-lazy-', true);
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

    public function testALazyCommandWithTheAttributeGetsNoRootWhateverNameItIsRunBy(): void
    {
        self::assertSame(['app:plain'], $this->runCommands(['app:lazy', 'app:lazy-alias', 'app:plain']));
    }

    /**
     * @param list<string> $commands
     * @return list<string> the commands that got a root span
     */
    private function runCommands(array $commands): array
    {
        $kernel = new LazyCommandKernel($this->workDir);
        $application = new Application($kernel);
        $application->setAutoExit(false);
        $kernel->boot();
        $loader = $kernel->getContainer()->get('console.command_loader');
        self::assertInstanceOf(CommandLoaderInterface::class, $loader);
        self::assertInstanceOf(LazyCommand::class, $loader->get('app:lazy'));
        foreach ($commands as $name) {
            $exitCode = $application->run(new ArrayInput(['command' => $name]), new BufferedOutput());
            self::assertSame(0, $exitCode, $name);
        }
        $kernel->shutdown();

        return array_map(static fn(ImmutableSpan $span) => $span->getName(), $this->recorder->finishedSpans());
    }
}

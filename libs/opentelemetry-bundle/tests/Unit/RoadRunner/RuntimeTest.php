<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\RoadRunner;

use Keboola\OpenTelemetryBundle\RoadRunner\Runner;
use Keboola\OpenTelemetryBundle\RoadRunner\Runtime;
use PHPUnit\Framework\TestCase;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\Runtime\Runner\Symfony\ResponseRunner;

class RuntimeTest extends TestCase
{
    /** @var array<mixed> */
    private array $server;

    protected function setUp(): void
    {
        parent::setUp();
        $this->server = $_SERVER;
    }

    protected function tearDown(): void
    {
        $_SERVER = $this->server;
        parent::tearDown();
    }

    public function testRunsAKernelWithTheRoadRunnerRunner(): void
    {
        $runner = $this->runtime()->getRunner($this->createMock(HttpKernelInterface::class));

        self::assertInstanceOf(Runner::class, $runner);
    }

    public function testRunsEverythingElseAsSymfonyDoes(): void
    {
        $runner = $this->runtime()->getRunner(new Response());

        self::assertInstanceOf(ResponseRunner::class, $runner);
    }

    private function runtime(): Runtime
    {
        return new Runtime(['disable_dotenv' => true, 'error_handler' => false, 'debug' => false]);
    }
}

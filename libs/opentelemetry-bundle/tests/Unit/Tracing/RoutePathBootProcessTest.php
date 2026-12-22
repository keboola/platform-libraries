<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\Exception\EnvNotFoundException;
use Symfony\Component\Filesystem\Filesystem;

/**
 * The first boot of an application, where the warmer of the paths runs. The application runs in a process of its own,
 * as in RoutePathProcessTest.
 */
class RoutePathBootProcessTest extends TestCase
{
    private string $directory;

    protected function setUp(): void
    {
        parent::setUp();

        $this->directory = sys_get_temp_dir() . '/' . uniqid('otel-bundle-boot-', true);
        (new Filesystem())->mkdir($this->directory);
    }

    protected function tearDown(): void
    {
        (new Filesystem())->remove($this->directory);

        parent::tearDown();
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function debugProvider(): iterable
    {
        yield 'debug' => ['1'];
        yield 'no debug' => ['0'];
    }

    #[DataProvider('debugProvider')]
    public function testACommandRunsWhenTheRouterCannotBeBuilt(string $debug): void
    {
        $result = $this->boot('broken-router', $debug);

        self::assertSame(0, $result['exit']);
        self::assertSame(
            [['The paths of the routes cannot be written', EnvNotFoundException::class]],
            $result['warnings'],
        );
    }

    public function testACommandRunsInAnApplicationWithoutARouter(): void
    {
        $result = $this->boot('no-router', '1');

        self::assertFalse($result['router']);
        self::assertSame(0, $result['exit']);
        self::assertSame([], $result['warnings']);
    }

    /**
     * @return array{exit: int, router: bool, warnings: list<array{string, string|null}>}
     */
    private function boot(string $application, string $debug): array
    {
        $process = PhpProcess::run(
            'route-boot',
            ['TEST_DIRECTORY' => $this->directory, 'TEST_APPLICATION' => $application, 'TEST_DEBUG' => $debug],
            ['display_errors=stderr'],
        );
        /** @var array{exit: int, router: bool, warnings: list<array{string, string|null}>} $result */
        $result = $process->result();
        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringNotContainsString('Warning: ', $process->errorOutput);

        return $result;
    }
}

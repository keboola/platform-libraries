<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit;

use Keboola\OpenTelemetryBundle\DependencyInjection\KeboolaOpenTelemetryExtension;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\Filesystem\Filesystem;

class KeboolaOpenTelemetryBundleTest extends TestCase
{
    private string $workDir;

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-', true);
        (new Filesystem())->mkdir($this->workDir);
    }

    protected function tearDown(): void
    {
        (new Filesystem())->remove($this->workDir);

        parent::tearDown();
    }

    public function testKernelBootsWithMinimalConfig(): void
    {
        $kernel = new TestKernel(['app_name' => 'my-app'], $this->workDir);
        $kernel->boot();

        $extension = $kernel->getBundle('KeboolaOpenTelemetryBundle')->getContainerExtension();

        self::assertInstanceOf(KeboolaOpenTelemetryExtension::class, $extension);
        self::assertSame('keboola_open_telemetry', $extension->getAlias());

        $kernel->shutdown();
    }

    public function testKernelDoesNotBootWithoutAppName(): void
    {
        $kernel = new TestKernel([], $this->workDir);

        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage('"app_name"');

        $kernel->boot();
    }
}

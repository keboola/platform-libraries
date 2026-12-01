<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit;

use Generator;
use Keboola\OpenTelemetryBundle\DependencyInjection\KeboolaOpenTelemetryExtension;
use Keboola\OpenTelemetryBundle\Naming\Attr;
use PHPUnit\Framework\Attributes\DataProvider;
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

    public function testBootGivesTheAppNameToTheNamingHelper(): void
    {
        Attr::setAppName('before-boot');
        $kernel = new TestKernel(['app_name' => 'my-app'], $this->workDir);
        $kernel->boot();

        self::assertSame('my-app.event', Attr::app('event'));

        $kernel->shutdown();
    }

    public static function buildTimeEnvironmentVariableProvider(): Generator
    {
        $app = ['app_name' => 'my-app'];
        yield 'app_name' => [['app_name' => '%env(TEST_VALUE)%'], 'app_name'];
        yield 'app_name with a text around the variable' => [['app_name' => 'my-%env(TEST_VALUE)%'], 'app_name'];
        yield 'console.enabled' => [$app + ['console' => ['enabled' => '%env(bool:TEST_VALUE)%']], 'console.enabled'];
        yield 'messenger.enabled' => [
            $app + ['messenger' => ['enabled' => '%env(bool:TEST_VALUE)%']],
            'messenger.enabled',
        ];
        yield 'messenger.propagation' => [
            $app + ['messenger' => ['propagation' => '%env(bool:TEST_VALUE)%']],
            'messenger.propagation',
        ];
        yield 'logs.processor' => [$app + ['logs' => ['processor' => '%env(bool:TEST_VALUE)%']], 'logs.processor'];
        yield 'logs.swap_json_formatter' => [
            $app + ['logs' => ['swap_json_formatter' => '%env(bool:TEST_VALUE)%']],
            'logs.swap_json_formatter',
        ];
    }

    /**
     * @param array<string, mixed> $config
     */
    #[DataProvider('buildTimeEnvironmentVariableProvider')]
    public function testRejectsAnEnvironmentVariableForASettingReadAtBuildTime(array $config, string $setting): void
    {
        $kernel = new TestKernel($config, $this->workDir);

        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage(sprintf(
            'keboola_open_telemetry.%s is read when the container is built, an environment variable cannot set it',
            $setting,
        ));

        $kernel->boot();
    }

    public function testKernelDoesNotBootWithoutAppName(): void
    {
        $kernel = new TestKernel([], $this->workDir);

        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage('"app_name"');

        $kernel->boot();
    }
}

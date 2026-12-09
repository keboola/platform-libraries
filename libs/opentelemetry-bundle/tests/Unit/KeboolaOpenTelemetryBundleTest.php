<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit;

use Generator;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\ExportTestLoggerPass;
use Keboola\OpenTelemetryBundle\DependencyInjection\KeboolaOpenTelemetryExtension;
use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Keboola\OpenTelemetryBundle\Naming\Attr;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\DependencyInjection\Container;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\Filesystem\Filesystem;

class KeboolaOpenTelemetryBundleTest extends TestCase
{
    use SetsEnvironment;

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

    public function testBootsWithoutFailingWhenTheContainerWasBuiltWithoutTheBundle(): void
    {
        $bundle = new KeboolaOpenTelemetryBundle();
        // what a cached container of an application that has just added the bundle looks like
        $bundle->setContainer(new Container());

        $bundle->boot();

        $this->expectNotToPerformAssertions();
    }

    public static function noExportCheckProvider(): Generator
    {
        yield 'another environment' => ['prod', ''];
        yield 'a file that cannot be written' => ['test', '/missing'];
    }

    #[DataProvider('noExportCheckProvider')]
    public function testBootsAndWritesNoExportCheck(string $environment, string $suffix): void
    {
        $file = $this->workDir . '/export-check';
        touch($file);
        $this->setEnvironment(KeboolaOpenTelemetryBundle::EXPORT_CHECK_FILE_VARIABLE, $file . $suffix);
        $container = new Container();
        $container->setParameter('kernel.environment', $environment);
        $container->setParameter(KeboolaOpenTelemetryExtension::APP_NAME_PARAMETER, 'my-app');
        $bundle = new KeboolaOpenTelemetryBundle();
        $bundle->setContainer($container);

        $bundle->boot();

        self::assertSame('', file_get_contents($file));
    }

    public function testKeepsTheLoggerPrivateOutsideTheTestEnvironment(): void
    {
        $container = new ContainerBuilder();
        $container->setParameter('kernel.environment', 'prod');
        $container->register('logger', NullLogger::class);

        (new ExportTestLoggerPass())->process($container);

        self::assertFalse($container->has(ExportTestLoggerPass::SERVICE_ID));
    }

    public static function buildTimeEnvironmentVariableProvider(): Generator
    {
        $app = ['app_name' => 'my-app'];
        yield 'app_name' => [['app_name' => '%env(TEST_VALUE)%'], 'app_name'];
        yield 'app_name with a text around the variable' => [['app_name' => 'my-%env(TEST_VALUE)%'], 'app_name'];
        yield 'messenger.enabled' => [
            $app + ['messenger' => ['enabled' => '%env(bool:TEST_VALUE)%']],
            'messenger.enabled',
        ];
        yield 'messenger.propagation' => [
            $app + ['messenger' => ['propagation' => '%env(bool:TEST_VALUE)%']],
            'messenger.propagation',
        ];
        yield 'logs.processor' => [$app + ['logs' => ['processor' => '%env(bool:TEST_VALUE)%']], 'logs.processor'];
        yield 'logs.decorate_json_formatter' => [
            $app + ['logs' => ['decorate_json_formatter' => '%env(bool:TEST_VALUE)%']],
            'logs.decorate_json_formatter',
        ];
        yield 'build_warnings.missing_protobuf' => [
            $app + ['build_warnings' => ['missing_protobuf' => '%env(bool:TEST_VALUE)%']],
            'build_warnings.missing_protobuf',
        ];
        yield 'console.untraced_commands' => [
            $app + ['console' => ['untraced_commands' => ['%env(TEST_VALUE)%']]],
            'console.untraced_commands',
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

    public function testTakesTheAppNameFromTheParameterOfTheApplication(): void
    {
        Attr::setAppName('before-boot');
        $kernel = new TestKernel([], $this->workDir, ['app_name' => 'my-app']);
        $kernel->boot();

        self::assertSame('my-app.event', Attr::app('event'));

        $kernel->shutdown();
    }

    public function testResolvesAParameterThatRefersToAnotherParameter(): void
    {
        Attr::setAppName('before-boot');
        $kernel = new TestKernel([], $this->workDir, ['service' => 'my', 'app_name' => '%service%-app']);
        $kernel->boot();

        self::assertSame('my-app.event', Attr::app('event'));

        $kernel->shutdown();
    }

    public static function bundleConfigOverrideProvider(): Generator
    {
        yield 'another name' => [['app_name' => 'my-app']];
        yield 'a parameter with a capital letter' => [['app_name' => 'MyApp']];
        yield 'a parameter with an environment variable' => [['app_name' => '%env(TEST_VALUE)%']];
    }

    /**
     * @param array<string, string> $parameters
     */
    #[DataProvider('bundleConfigOverrideProvider')]
    public function testTheAppNameOfTheBundleConfigWins(array $parameters): void
    {
        Attr::setAppName('before-boot');
        $kernel = new TestKernel(['app_name' => 'other-app'], $this->workDir, $parameters);
        $kernel->boot();

        self::assertSame('other-app.event', Attr::app('event'));

        $kernel->shutdown();
    }

    public static function invalidParameterProvider(): Generator
    {
        $format = ' is not a valid name: use lowercase letters, digits, "_", "." and "-", and start with a letter';
        yield 'with a capital letter' => ['MyApp', 'app_name "MyApp"' . $format];
        yield 'with a percent sign' => ['my%%app', 'app_name "my%%app"' . $format];
        yield 'a semantic-convention namespace' => [
            'http',
            'app_name "http" starts with a semantic-convention namespace',
        ];
        yield 'empty' => ['', 'The path "keboola_open_telemetry.app_name" cannot contain an empty value'];
        yield 'null' => [null, 'The path "keboola_open_telemetry.app_name" cannot contain an empty value'];
        yield 'not a string' => [123, 'app_name must be a string'];
    }

    #[DataProvider('invalidParameterProvider')]
    public function testChecksTheAppNameThatComesFromTheParameter(
        string|int|null $parameter,
        string $expectedMessage,
    ): void {
        $kernel = new TestKernel([], $this->workDir, ['app_name' => $parameter]);

        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage($expectedMessage);

        $kernel->boot();
    }

    public static function environmentParameterProvider(): Generator
    {
        yield 'a variable' => [['app_name' => '%env(TEST_APP_NAME)%'], 'my-app', 'my-app.event'];
        yield 'a text around the variable' => [['app_name' => 'my-%env(TEST_APP_NAME)%'], 'app', 'my-app.event'];
        yield 'a variable behind another parameter' => [
            ['service' => '%env(TEST_APP_NAME)%', 'app_name' => '%service%'],
            'my-app',
            'my-app.event',
        ];
        yield 'a variable that wins over its default' => [
            ['env(TEST_APP_NAME)' => 'default-app', 'app_name' => '%env(TEST_APP_NAME)%'],
            'my-app',
            'my-app.event',
        ];
        yield 'the default of a variable that is not set' => [
            ['env(TEST_APP_NAME)' => 'default-app', 'app_name' => '%env(TEST_APP_NAME)%'],
            null,
            'default-app.event',
        ];
    }

    /**
     * @param array<string, string> $parameters
     */
    #[DataProvider('environmentParameterProvider')]
    public function testResolvesAParameterThatHoldsAnEnvironmentVariable(
        array $parameters,
        ?string $variable,
        string $expectedKey,
    ): void {
        if ($variable !== null) {
            $this->setEnvironment('TEST_APP_NAME', $variable);
        }
        Attr::setAppName('before-boot');
        $kernel = new TestKernel([], $this->workDir, $parameters);
        $kernel->boot();

        self::assertSame($expectedKey, Attr::app('event'));

        $kernel->shutdown();
    }

    public function testTheCompiledContainerKeepsTheValueOfTheVariable(): void
    {
        $parameters = ['app_name' => '%env(TEST_APP_NAME)%'];
        $this->setEnvironment('TEST_APP_NAME', 'my-app');
        $build = new TestKernel([], $this->workDir, $parameters);
        $build->boot();
        $build->shutdown();

        $this->setEnvironment('TEST_APP_NAME', 'other-app');
        Attr::setAppName('before-boot');
        $kernel = new TestKernel([], $this->workDir, $parameters);
        $kernel->boot();

        self::assertSame('my-app.event', Attr::app('event'));

        $kernel->shutdown();
    }

    public function testRejectsTheParameterWithAnEnvironmentVariableWrittenInTheBundleConfig(): void
    {
        $this->setEnvironment('TEST_APP_NAME', 'my-app');
        $kernel = new TestKernel(
            ['app_name' => '%app_name%'],
            $this->workDir,
            ['app_name' => '%env(TEST_APP_NAME)%'],
        );

        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage(
            'keboola_open_telemetry.app_name is read when the container is built, '
                . 'an environment variable cannot set it',
        );

        $kernel->boot();
    }

    public static function invalidVariableProvider(): Generator
    {
        yield 'with a capital letter' => [
            'MyApp',
            'app_name "MyApp" is not a valid name: use lowercase letters, digits, "_", "." and "-", '
                . 'and start with a letter',
        ];
        yield 'a semantic-convention namespace' => [
            'http',
            'app_name "http" starts with a semantic-convention namespace',
        ];
        yield 'empty' => ['', 'The path "keboola_open_telemetry.app_name" cannot contain an empty value'];
    }

    #[DataProvider('invalidVariableProvider')]
    public function testChecksTheAppNameThatComesFromAnEnvironmentVariable(
        string $variable,
        string $expectedMessage,
    ): void {
        $this->setEnvironment('TEST_APP_NAME', $variable);
        $kernel = new TestKernel([], $this->workDir, ['app_name' => '%env(TEST_APP_NAME)%']);

        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage($expectedMessage);

        $kernel->boot();
    }

    public function testFailsWhenTheVariableOfTheParameterIsNotSet(): void
    {
        $kernel = new TestKernel([], $this->workDir, ['app_name' => '%env(TEST_APP_NAME)%']);

        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage(
            'keboola_open_telemetry.app_name is read when the container is built, and the environment variable '
                . 'behind the parameter "app_name" is not set: set it for the build, or set "app_name" in the '
                . '"keboola_open_telemetry" config. Environment variable not found: "TEST_APP_NAME".',
        );

        $kernel->boot();
    }

    public function testKernelDoesNotBootWithoutAppName(): void
    {
        $kernel = new TestKernel([], $this->workDir);

        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage(
            'keboola_open_telemetry.app_name has no value: define the container parameter "app_name", '
                . 'or set "app_name" in the "keboola_open_telemetry" config',
        );

        $kernel->boot();
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Filesystem\Filesystem;

/**
 * What the package sets for #[WithSpan] while Composer loads it, and what php.ini keeps.
 */
class WithSpanHooksTest extends TestCase
{
    private const OWN_PRE = 'Keboola\OpenTelemetryBundle\Tracing\withSpanPre';
    private const OWN_POST = 'Keboola\OpenTelemetryBundle\Tracing\withSpanPost';
    private const SDK_PRE = 'OpenTelemetry\API\Instrumentation\WithSpanHandler::pre';
    private const SDK_POST = 'OpenTelemetry\API\Instrumentation\WithSpanHandler::post';
    private const ENVIRONMENT = ['OTEL_PHP_AUTOLOAD_ENABLED' => 'true', 'OTEL_TRACES_EXPORTER' => 'none'];

    private string $iniDirectory;

    protected function setUp(): void
    {
        parent::setUp();

        $this->iniDirectory = sys_get_temp_dir() . '/' . uniqid('otel-bundle-ini-', true);
        (new Filesystem())->mkdir($this->iniDirectory);
    }

    protected function tearDown(): void
    {
        (new Filesystem())->remove($this->iniDirectory);

        parent::tearDown();
    }

    /**
     * With php.ini of the test image, which sets none of the settings.
     */
    public function testTurnsTheAttributesOnWhenPhpIniSetsNothing(): void
    {
        $result = PhpProcess::run('attr-hooks', self::ENVIRONMENT + ['TEST_RUN_EARLY' => 'true'])->result();

        self::assertSame(
            [
                'enabled' => true,
                'pre' => self::OWN_PRE,
                'post' => self::OWN_POST,
                // a class that was loaded before the package turned the attributes on
                'loadedEarly' => 'loaded early',
                // a method that ran before: the extension has decided that it has no hooks
                'ranEarly' => null,
            ],
            $result,
        );
    }

    public static function enabledProvider(): Generator
    {
        foreach (['On', '1', '"On"', 'true'] as $value) {
            yield $value => [$value, true];
        }
        foreach (['Off', '0', '"Off"', 'false', 'no', 'none', ''] as $value) {
            yield 'off: ' . $value => [$value, false];
        }
    }

    #[DataProvider('enabledProvider')]
    public function testKeepsTheSwitchOfAPhpIniFile(string $value, bool $enabled): void
    {
        $result = $this->runWithIniFile('opentelemetry.attr_hooks_enabled=' . $value);

        self::assertSame($enabled, $result['enabled']);
        self::assertSame($enabled ? 'loaded early' : null, $result['loadedEarly']);
    }

    public static function commandLineProvider(): Generator
    {
        yield 'On' => ['On', true];
        yield 'Off' => ['Off', false];
    }

    #[DataProvider('commandLineProvider')]
    public function testKeepsTheSwitchOfTheCommandLine(string $value, bool $enabled): void
    {
        $result = PhpProcess::run(
            'attr-hooks',
            self::ENVIRONMENT,
            ['opentelemetry.attr_hooks_enabled=' . $value],
        )->result();

        self::assertSame($enabled, $result['enabled']);
        self::assertSame($enabled ? 'loaded early' : null, $result['loadedEarly']);
    }

    public static function ownHandlerProvider(): Generator
    {
        yield 'both' => [
            'opentelemetry.attr_pre_handler_function=' . self::SDK_PRE . "\n"
                . 'opentelemetry.attr_post_handler_function=' . self::SDK_POST,
        ];
        yield 'the one before the call' => ['opentelemetry.attr_pre_handler_function=' . self::SDK_PRE];
        yield 'the one after the call' => ['opentelemetry.attr_post_handler_function=' . self::SDK_POST];
    }

    #[DataProvider('ownHandlerProvider')]
    public function testSetsNoHandlerWhenPhpIniSetsOne(string $ini): void
    {
        $result = $this->runWithIniFile($ini);

        self::assertSame(self::SDK_PRE, $result['pre']);
        self::assertSame(self::SDK_POST, $result['post']);
        self::assertTrue($result['enabled']);
    }

    public static function tracingOffProvider(): Generator
    {
        yield 'not set' => [[]];
        yield 'false' => [['OTEL_PHP_AUTOLOAD_ENABLED' => 'false']];
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('tracingOffProvider')]
    public function testLeavesTheAttributesOffWhileTracingIsOff(array $environment): void
    {
        $result = PhpProcess::run('attr-hooks', $environment)->result();

        self::assertFalse($result['enabled']);
        self::assertNull($result['loadedEarly']);
        self::assertSame(self::SDK_PRE, $result['pre']);
        self::assertSame(self::SDK_POST, $result['post']);
    }

    /**
     * For a deployment that turns the attributes on in php.ini and wires its own tracer provider.
     */
    public function testSetsTheHandlersWhilePhpIniTurnsTheAttributesOnWithTracingOff(): void
    {
        $result = PhpProcess::run('attr-hooks', [], ['opentelemetry.attr_hooks_enabled=On'])->result();

        self::assertTrue($result['enabled']);
        self::assertSame(self::OWN_PRE, $result['pre']);
        self::assertSame(self::OWN_POST, $result['post']);
    }

    /**
     * The php_admin_value of an FPM pool or of Apache is not in php.ini: only ini_get() sees it.
     */
    public function testSetsTheHandlersWhileAnAdminValueTurnsTheAttributesOnWithTracingOff(): void
    {
        $result = PhpProcess::run('attr-hooks', ['TEST_RUNTIME_INI' => 'opentelemetry.attr_hooks_enabled=1'])->result();

        self::assertTrue($result['enabled']);
        self::assertSame(self::OWN_PRE, $result['pre']);
        self::assertSame(self::OWN_POST, $result['post']);
    }

    public function testChangesNothingWithADisabledSdk(): void
    {
        $result = PhpProcess::run('attr-hooks', self::ENVIRONMENT + ['OTEL_SDK_DISABLED' => 'true'])->result();

        self::assertFalse($result['enabled']);
        self::assertSame(self::SDK_PRE, $result['pre']);
        self::assertSame(self::SDK_POST, $result['post']);
    }

    /**
     * @return array<string, mixed>
     */
    private function runWithIniFile(string $ini): array
    {
        file_put_contents($this->iniDirectory . '/zz-test.ini', $ini . "\n");

        // the leading separator keeps the directory of the image, which loads the extensions
        return PhpProcess::run(
            'attr-hooks',
            self::ENVIRONMENT + ['PHP_INI_SCAN_DIR' => PATH_SEPARATOR . $this->iniDirectory],
        )->result();
    }
}

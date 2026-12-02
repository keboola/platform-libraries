<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Generator;
use Keboola\OpenTelemetryBundle\Sdk\Switches;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
use OpenTelemetry\API\Behavior\Internal\Logging;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class SwitchesTest extends TestCase
{
    use SetsEnvironment;

    private const NAME = 'KBC_OTEL_TEST_SWITCH';

    private ArrayLogWriter $log;

    protected function setUp(): void
    {
        parent::setUp();

        $this->setEnvironment('OTEL_PHP_AUTOLOAD_ENABLED', 'true');
        $this->log = new ArrayLogWriter();
        Logging::setLogWriter($this->log);
    }

    protected function tearDown(): void
    {
        Logging::reset();

        parent::tearDown();
    }

    public static function knownValueProvider(): Generator
    {
        $forms = ['true' => true, 'false' => false, 'on' => true, 'off' => false, '1' => true, '0' => false];
        $forms += ['yes' => true, 'no' => false];
        foreach ($forms + ['TRUE' => true, 'False' => false, 'On' => true, 'OFF' => false] as $value => $isOn) {
            yield 'value ' . $value => [(string) $value, $isOn];
        }
        yield 'value Yes' => ['Yes', true];
        yield 'value nO' => ['nO', false];
        yield 'value with spaces around' => [' off ', false];
        yield 'value with a line break' => ["on\n", true];
    }

    #[DataProvider('knownValueProvider')]
    public function testReadsTheCommonFormsOfABoolean(string $value, bool $isOn): void
    {
        $this->setEnvironment(self::NAME, $value);

        // the opposite default, so that the result comes from the value
        self::assertSame($isOn, Switches::isOn(self::NAME, !$isOn));
        self::assertSame([], $this->log->records);
    }

    public static function defaultProvider(): Generator
    {
        yield 'on by default' => [true];
        yield 'off by default' => [false];
    }

    #[DataProvider('defaultProvider')]
    public function testUsesTheDefaultWithoutAValue(bool $default): void
    {
        self::assertSame($default, Switches::isOn(self::NAME, $default));
        $this->setEnvironment(self::NAME, '');
        self::assertSame($default, Switches::isOn(self::NAME, $default));
        self::assertSame([], $this->log->records);
    }

    #[DataProvider('defaultProvider')]
    public function testUsesTheDefaultForAnUnknownValueAndWarnsOnce(bool $default): void
    {
        // a value of its own for each case: the package warns about a value once per process
        $this->setEnvironment(self::NAME, 'enabled-' . (int) $default);

        self::assertSame($default, Switches::isOn(self::NAME, $default));
        self::assertSame($default, Switches::isOn(self::NAME, $default));

        self::assertCount(1, $this->log->records);
        self::assertStringContainsString(self::NAME, (string) json_encode($this->log->records[0]));
    }

    public static function positiveIntegerProvider(): Generator
    {
        yield 'plain' => ['2', 2];
        yield 'with spaces around' => [' 45 ', 45];
        yield 'large' => ['3600', 3600];
    }

    #[DataProvider('positiveIntegerProvider')]
    public function testReadsAPositiveInteger(string $value, int $expected): void
    {
        $this->setEnvironment(self::NAME, $value);

        self::assertSame($expected, Switches::positiveInteger(self::NAME, 30, 3600));
        self::assertSame([], $this->log->records);
    }

    public function testAPositiveIntegerUsesTheDefaultWithoutAValue(): void
    {
        self::assertSame(30, Switches::positiveInteger(self::NAME, 30, 3600));
        $this->setEnvironment(self::NAME, '');
        self::assertSame(30, Switches::positiveInteger(self::NAME, 30, 3600));
        self::assertSame([], $this->log->records);
    }

    public static function invalidIntegerProvider(): Generator
    {
        $invalid = ['0', '-5', '1.5', 'abc', '1e3', '10s', '+0', '3601', '9223372036', '10000000000'];
        foreach ([...$invalid, '99999999999999999999'] as $value) {
            yield 'value ' . $value => [$value];
        }
    }

    #[DataProvider('invalidIntegerProvider')]
    public function testAnInvalidPositiveIntegerUsesTheDefaultAndWarnsOnce(string $value): void
    {
        $this->setEnvironment(self::NAME, $value);

        self::assertSame(30, Switches::positiveInteger(self::NAME, 30, 3600));
        self::assertSame(30, Switches::positiveInteger(self::NAME, 30, 3600));

        self::assertCount(1, $this->log->records);
        self::assertStringContainsString(self::NAME, (string) json_encode($this->log->records[0]));
    }

    public static function tracingOffProvider(): Generator
    {
        yield 'not set' => [null];
        yield 'false' => ['false'];
    }

    #[DataProvider('tracingOffProvider')]
    public function testWarnsAboutNothingWhileTracingIsOff(?string $autoload): void
    {
        $this->setEnvironment('OTEL_PHP_AUTOLOAD_ENABLED', $autoload ?? '');
        // a value of its own for each case: the package warns about a value once per process
        $this->setEnvironment(self::NAME, 'maybe-' . ($autoload ?? 'unset'));

        self::assertTrue(Switches::isOn(self::NAME, true));
        self::assertNull(Switches::get(self::NAME));
        self::assertSame(30, Switches::positiveInteger(self::NAME, 30, 3600));
        self::assertSame([], $this->log->records);
    }
}

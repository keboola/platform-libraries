<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Testing;

use Closure;
use Generator;
use InvalidArgumentException;
use Keboola\OpenTelemetryBundle\Testing\PhpRun;
use Keboola\OpenTelemetryBundle\Testing\SeededCanaryTestCase;
use LogicException;
use PHPUnit\Framework\AssertionFailedError;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * The canary helper, used on a script that puts a secret where the test says.
 */
class SeededCanaryTestCaseTest extends SeededCanaryTestCase
{
    public function testEveryCanaryIsItsOwnAndSafeInUrlsSqlAndJson(): void
    {
        $first = $this->canary('first');
        $second = $this->canary('second');

        self::assertMatchesRegularExpression('~^cnry[0-9a-f]{24}$~D', $first);
        self::assertNotSame($first, $second);
    }

    public function testPassesWhenTheSecretIsRedactedBeforeTheExport(): void
    {
        $run = $this->probe('url', $this->canary('webhook'));

        self::assertSame(0, $run->exitCode, $run->errorOutput);
        self::assertSame('done', $run->output);
        self::assertEqualsCanonicalizing(['probe span', 'probe unit'], $this->exportedSpanNames());
        $this->assertNoCanaryExported();
    }

    public static function reducedRedactionProvider(): Generator
    {
        yield 'off' => ['off'];
        yield 'one area' => ['sql'];
        yield 'every area but url' => ['error,header,sql,token,process'];
    }

    #[DataProvider('reducedRedactionProvider')]
    public function testForcesRedactionOnWhateverTheEnvironmentSays(string $value): void
    {
        $inherited = getenv('KBC_OTEL_REDACTION');
        putenv('KBC_OTEL_REDACTION=' . $value);
        try {
            $inheritedRun = $this->probe('url', $this->canary('inherited'));
            $givenRun = $this->probe('url', $this->canary('given'), ['KBC_OTEL_REDACTION' => $value]);
        } finally {
            putenv($inherited === false ? 'KBC_OTEL_REDACTION' : 'KBC_OTEL_REDACTION=' . $inherited);
        }

        self::assertSame(0, $inheritedRun->exitCode, $inheritedRun->errorOutput);
        self::assertSame(0, $givenRun->exitCode, $givenRun->errorOutput);
        $this->assertNoCanaryExported();
    }

    public static function reducedRedactionInPhpIniProvider(): Generator
    {
        // php.ini makes an unquoted off empty, which turns every area on by itself
        yield 'zero' => ['0'];
        yield 'one area' => ['sql'];
        yield 'every area but url' => ['error,header,sql,token,process'];
    }

    #[DataProvider('reducedRedactionInPhpIniProvider')]
    public function testForcesRedactionOnWhateverPhpIniSays(string $value): void
    {
        $run = $this->probe('url', $this->canary('php.ini'), [], ['-d', 'KBC_OTEL_REDACTION=' . $value]);

        self::assertSame(0, $run->exitCode, $run->errorOutput);
        self::assertEqualsCanonicalizing(['probe span', 'probe unit'], $this->exportedSpanNames());
        $this->assertNoCanaryExported();
    }

    public static function exportTurnedOffInPhpIniProvider(): Generator
    {
        yield 'the SDK' => ['OTEL_SDK_DISABLED="true"'];
        yield 'the exporter' => ['OTEL_TRACES_EXPORTER="none"'];
        yield 'the sampler' => ['OTEL_TRACES_SAMPLER="always_off"'];
    }

    #[DataProvider('exportTurnedOffInPhpIniProvider')]
    public function testRecordsEverySpanWhateverPhpIniSays(string $setting): void
    {
        $run = $this->probe('nothing', $this->canary('value'), [], ['-d', $setting]);

        self::assertSame(0, $run->exitCode, $run->errorOutput);
        self::assertEqualsCanonicalizing(['probe span', 'probe unit'], $this->exportedSpanNames());
    }

    public function testTelemetryEnvironmentTurnsEverySpanOn(): void
    {
        $environment = $this->telemetryEnvironment();

        self::assertSame('false', $environment['OTEL_SDK_DISABLED']);
        self::assertSame('otlp', $environment['OTEL_TRACES_EXPORTER']);
        self::assertSame('always_on', $environment['OTEL_TRACES_SAMPLER']);
    }

    public function testTelemetryEnvironmentForcesRedactionOn(): void
    {
        self::assertSame('on', $this->telemetryEnvironment()['KBC_OTEL_REDACTION']);
    }

    public static function exportedPlaceProvider(): Generator
    {
        yield 'a span attribute' => ['attribute', '/v1/traces'];
        yield 'an event attribute' => ['event', '/v1/traces'];
        yield 'in upper case' => ['upper case', '/v1/traces'];
    }

    #[DataProvider('exportedPlaceProvider')]
    public function testFailsAndNamesTheCanaryThatWasExported(string $place, string $path): void
    {
        $secret = $this->canary('api-password');
        $this->canary('another');

        $this->probe($place, $secret);

        $message = $this->failureOf(fn() => $this->assertNoCanaryExported());
        self::assertStringContainsString('"api-password" was exported to ' . $path, $message);
        self::assertStringNotContainsString('"another"', $message);
        // a test report is a log too
        self::assertStringNotContainsStringIgnoringCase($secret, $message);
    }

    public static function exportedSignalProvider(): Generator
    {
        yield 'metrics' => ['metric', ['OTEL_METRICS_EXPORTER' => 'otlp'], '/v1/metrics'];
        yield 'logs' => ['log record', ['OTEL_LOGS_EXPORTER' => 'otlp'], '/v1/logs'];
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('exportedSignalProvider')]
    public function testSearchesEverySignalThatTheCodeExports(string $place, array $environment, string $path): void
    {
        $this->probe($place, $this->canary('value'), $environment);

        self::assertStringContainsString(
            '"value" was exported to ' . $path,
            $this->failureOf(fn() => $this->assertNoCanaryExported()),
        );
    }

    public function testSearchesTheResourceAndACompressedExport(): void
    {
        $secret = $this->canary('resource');

        $this->probe('nothing', $secret, [
            'OTEL_RESOURCE_ATTRIBUTES' => 'my-app.value=' . $secret,
            'OTEL_EXPORTER_OTLP_COMPRESSION' => 'gzip',
        ]);

        self::assertEqualsCanonicalizing(['probe span', 'probe unit'], $this->exportedSpanNames());
        self::assertStringContainsString(
            '"resource" was exported to /v1/traces',
            $this->failureOf(fn() => $this->assertNoCanaryExported()),
        );
    }

    public static function encodingProvider(): Generator
    {
        yield 'percent encoded' => ['url encoded'];
        yield 'form encoded' => ['form encoded'];
        yield 'JSON escaped' => ['json'];
    }

    #[DataProvider('encodingProvider')]
    public function testFindsASecretOfTheServiceAlsoEncoded(string $place): void
    {
        $secret = $this->watchSecret('connection-string', 'pass word/with:"signs"@é');

        $this->probe($place, $secret);

        self::assertStringContainsString(
            '"connection-string" was exported',
            $this->failureOf(fn() => $this->assertNoCanaryExported()),
        );
    }

    public function testFailsWhenNothingWasExported(): void
    {
        $this->probe('no span', $this->canary('value'));

        self::assertStringContainsString(
            'No span was exported',
            $this->failureOf(fn() => $this->assertNoCanaryExported()),
        );
    }

    public function testFailsWhenNoCanaryWasPlanted(): void
    {
        $this->probe('nothing', 'harmless value');

        self::assertStringContainsString(
            'No canary was planted',
            $this->failureOf(fn() => $this->assertNoCanaryExported()),
        );
    }

    public function testAKnownLeakIsAllowedAndMustStillHappen(): void
    {
        $this->probe('attribute', $this->canary('known'));
        $this->canary('fixed');

        $this->assertNoCanaryExported(['known' => 'a plain attribute is not redacted']);

        self::assertStringContainsString(
            '"fixed" is listed as a known leak (an old limit) and was not exported',
            $this->failureOf(fn() => $this->assertNoCanaryExported([
                'known' => 'a plain attribute is not redacted',
                'fixed' => 'an old limit',
            ])),
        );
    }

    public function testRefusesAKnownLeakThatIsNoCanary(): void
    {
        $this->probe('nothing', $this->canary('value'));

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('"vlaue" is listed as a known leak and is no canary of this test');

        $this->assertNoCanaryExported(['vlaue' => 'a typo']);
    }

    public static function outputProvider(): Generator
    {
        yield 'the standard output' => ['stdout'];
        yield 'the error output' => ['stderr'];
    }

    #[DataProvider('outputProvider')]
    public function testSearchesTheOutputOfTheProcessAsItsLogs(string $place): void
    {
        $this->probe($place, $this->canary('value'));

        $this->assertNoCanaryExported();
        self::assertStringContainsString(
            '"value" is in the logs',
            $this->failureOf(fn() => $this->assertNoCanaryInLogs()),
        );
        $this->assertNoCanaryInLogs(['value' => 'the application writes it']);
    }

    public function testSearchesTheLogsThatTheTestCollects(): void
    {
        $secret = $this->canary('value');
        $this->probe('nothing', $secret);
        $this->assertNoCanaryInLogs();

        $this->collectLog('{"message":"failed with ' . $secret . '"}');

        self::assertStringContainsString(
            '"value" is in the logs',
            $this->failureOf(fn() => $this->assertNoCanaryInLogs()),
        );
    }

    public function testFailsWhenThereIsNoLogToSearch(): void
    {
        $this->canary('value');

        self::assertStringContainsString(
            'No log was collected',
            $this->failureOf(fn() => $this->assertNoCanaryInLogs()),
        );
    }

    public function testReturnsHowTheProcessEnded(): void
    {
        $run = $this->probe('failure', $this->canary('value'));

        self::assertSame(3, $run->exitCode);
    }

    public function testTheProcessGetsTheEnvironmentOfTheTestWithoutItsOtelEndpoints(): void
    {
        // what a deployment or a developer's shell may hold
        putenv('OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://collector.invalid:4318/v1/traces');
        putenv('OTEL_SDK_DISABLED=true');
        putenv('PROBE_PLACE=nothing');
        try {
            $this->runPhp([dirname(__DIR__, 2) . '/Support/app/canary-probe.php']);
        } finally {
            putenv('OTEL_EXPORTER_OTLP_TRACES_ENDPOINT');
            putenv('OTEL_SDK_DISABLED');
            putenv('PROBE_PLACE');
        }

        self::assertEqualsCanonicalizing(['probe span', 'probe unit'], $this->exportedSpanNames());
    }

    public function testTheProcessExportsWhenTheTestsRunAsAComposerScript(): void
    {
        // the SDK does not start in a process that has it: Composer sets it for its scripts, such as `composer tests`
        $before = getenv('COMPOSER_DEV_MODE');
        putenv('COMPOSER_DEV_MODE=1');
        try {
            $this->runPhp([dirname(__DIR__, 2) . '/Support/app/canary-probe.php'], ['PROBE_PLACE' => 'nothing']);
        } finally {
            putenv($before === false ? 'COMPOSER_DEV_MODE' : 'COMPOSER_DEV_MODE=' . $before);
        }

        self::assertEqualsCanonicalizing(['probe span', 'probe unit'], $this->exportedSpanNames());
    }

    public function testTheProcessGetsNoOtelSettingOfTheEnvironmentOfTheTest(): void
    {
        // each of them would hide a leak: one cuts the canary, one leaves out the spans of the instrumentations
        $settings = ['OTEL_ATTRIBUTE_VALUE_LENGTH_LIMIT' => '4', 'OTEL_PHP_DISABLED_INSTRUMENTATIONS' => 'all'];
        $before = array_map(getenv(...), array_combine(array_keys($settings), array_keys($settings)));
        foreach ($settings as $name => $value) {
            putenv($name . '=' . $value);
        }
        try {
            $this->probe('attribute', $this->canary('value'));
            $run = $this->runPhp(['-r', 'echo json_encode(getenv());']);
        } finally {
            foreach ($before as $name => $value) {
                putenv($value === false ? $name : $name . '=' . $value);
            }
        }

        self::assertStringContainsString(
            '"value" was exported',
            $this->failureOf(fn() => $this->assertNoCanaryExported()),
        );
        $environment = json_decode($run->output, true);
        self::assertIsArray($environment);
        self::assertSame([], array_intersect_key($environment, $settings));
    }

    public function testFailsWhenAProcessReportsAnErrorOfOpenTelemetry(): void
    {
        // the spans arrive, the metrics do not: nobody listens on port 1
        $this->probe('metric', $this->canary('value'), [
            'OTEL_METRICS_EXPORTER' => 'otlp',
            'OTEL_EXPORTER_OTLP_METRICS_ENDPOINT' => 'http://127.0.0.1:1/v1/metrics',
        ]);
        self::assertContains('probe span', $this->exportedSpanNames());

        self::assertStringContainsString(
            'OpenTelemetry: [error]',
            $this->failureOf(fn() => $this->assertNoCanaryExported()),
        );
    }

    public function testRefusesALabelUsedTwiceAndAShortSecret(): void
    {
        $this->canary('value');
        try {
            $this->canary('value');
            self::fail('The label was taken twice');
        } catch (LogicException $e) {
            self::assertStringContainsString('"value"', $e->getMessage());
        }

        $this->expectException(InvalidArgumentException::class);
        $this->watchSecret('pin', '1234567');
    }

    /**
     * @param array<string, string> $environment
     * @param list<string> $options of the `php` command
     */
    private function probe(string $place, string $secret, array $environment = [], array $options = []): PhpRun
    {
        return $this->runPhp(
            [...$options, dirname(__DIR__, 2) . '/Support/app/canary-probe.php'],
            ['PROBE_PLACE' => $place, 'PROBE_SECRET' => $secret] + $environment,
        );
    }

    /**
     * @param Closure(): void $assertion
     */
    private function failureOf(Closure $assertion): string
    {
        try {
            $assertion();
        } catch (AssertionFailedError $e) {
            return $e->getMessage();
        }
        self::fail('The assertion passed');
    }
}

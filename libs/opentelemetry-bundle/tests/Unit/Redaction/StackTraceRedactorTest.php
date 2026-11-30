<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Redaction;

use Keboola\OpenTelemetryBundle\Redaction\StackTraceRedactor;
use OpenTelemetry\SDK\Common\Exception\StackTraceFormatter;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class StackTraceRedactorTest extends TestCase
{
    public function testKeepsClassNamesAndFramesOnly(): void
    {
        $trace = "GuzzleHttp.Exception.ServerException: Server error:\nSECRET-CANARY body\n\n"
            . "\tat GuzzleHttp.Exception.RequestException.create(RequestException.php:113)\n"
            . "\tat {closure:/app/src/a.php:72}(a.php:72)\n"
            . "\tat {main}(index.php)\n"
            . "Caused by: RuntimeException: SECRET-CANARY\n"
            . "SECRET-CANARY second line\n"
            . "Caused by: SECRET-CANARY\n"
            . "\tat Foo.bar(Unknown Source)\n"
            . "\t... 4 more\n"
            . 'Caused by: App.Failure';

        self::assertSame(
            "GuzzleHttp.Exception.ServerException: [redacted]\n"
            . "\tat GuzzleHttp.Exception.RequestException.create(RequestException.php:113)\n"
            . "\tat {closure:/app/src/a.php:72}(a.php:72)\n"
            . "\tat {main}(index.php)\n"
            . "Caused by: RuntimeException: [redacted]\n"
            . "\tat Foo.bar(Unknown Source)\n"
            . "\t... 4 more\n"
            . 'Caused by: App.Failure',
            StackTraceRedactor::removeMessages($trace),
        );
    }

    public function testHandlesTheFormatOfTheSdk(): void
    {
        $exception = new RuntimeException(
            "SECRET-CANARY\n\tbody",
            0,
            new RuntimeException('SECRET-CANARY previous'),
        );

        $redacted = StackTraceRedactor::removeMessages(StackTraceFormatter::format($exception));

        self::assertStringStartsWith("RuntimeException: [redacted]\n\tat ", $redacted);
        self::assertStringContainsString("\nCaused by: RuntimeException: [redacted]\n\tat ", $redacted);
        self::assertStringNotContainsString('SECRET-CANARY', $redacted);
    }

    public function testReplacesAnUnknownFormat(): void
    {
        self::assertSame(
            '[redacted]',
            StackTraceRedactor::removeMessages("#0 /app/a.php(12): Foo->bar('SECRET-CANARY')\n#1 {main}"),
        );
    }
}

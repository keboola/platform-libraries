<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Redaction;

use Generator;
use Keboola\OpenTelemetryBundle\Redaction\TokenRedactor;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class TokenRedactorTest extends TestCase
{
    private const SECRET = 'SECRETcanary0123456789ABCDEFGHIJKLMNOPQR';

    public static function redactedProvider(): Generator
    {
        $classic = '123-4567-' . self::SECRET;
        $manage = '4567-' . self::SECRET;

        yield 'prefixed token' => ['token kbc_sapi_SECRET-CANARY_x ok', 'token [redacted] ok'];
        yield 'prefixed token at the start' => ['kbc_at_SECRET-CANARY', '[redacted]'];

        foreach (['classic' => $classic, 'Manage' => $manage] as $name => $token) {
            yield $name . ' in plain text' => ['failed with ' . $token . ' today', 'failed with [redacted] today'];
            yield $name . ' at the start' => [$token . ' was used', '[redacted] was used'];
            yield $name . ' at the end' => ['used ' . $token, 'used [redacted]'];
            yield $name . ' alone' => [$token, '[redacted]'];
            yield $name . ' in a URL path' => [
                'https://connection.test/v2/storage/' . $token . '/files',
                'https://connection.test/v2/storage/[redacted]/files',
            ];
            yield $name . ' in JSON' => [
                '{"token":"' . $token . '","id":7}',
                '{"token":"[redacted]","id":7}',
            ];
            yield $name . ' in single quotes' => ["token '" . $token . "' invalid", "token '[redacted]' invalid"];
            yield $name . ' next to punctuation' => [
                '(' . $token . '), [' . $token . ']; ' . $token . '.',
                '([redacted]), [[redacted]]; [redacted].',
            ];
            yield $name . ' after an equals sign' => ['token=' . $token . '&x=1', 'token=[redacted]&x=1'];
            yield $name . ' after a colon' => ['Token: ' . $token, 'Token: [redacted]'];
            yield $name . ' on a line of its own' => ["a\n" . $token . "\nb", "a\n[redacted]\nb"];
            yield $name . ' twice' => [$token . ' ' . $token, '[redacted] [redacted]'];
        }

        yield 'classic in a JSON string with an escaped line break' => [
            '"x ' . $classic . '\n"',
            '"x [redacted]\n"',
        ];
        yield 'all lower case letters' => ['9-8-' . str_repeat('a', 40), '[redacted]'];
        yield 'all digits' => ['9-8-' . str_repeat('1', 40), '[redacted]'];
        yield 'after an underscore' => ['token_' . $classic, 'token_[redacted]'];
        yield 'after letters and a dash' => ['key-' . $classic, 'key-[redacted]'];
    }

    #[DataProvider('redactedProvider')]
    public function testRedactsTokens(string $text, string $expected): void
    {
        self::assertSame($expected, TokenRedactor::redact($text));
    }

    public static function keptProvider(): Generator
    {
        $hash = str_repeat('0123456789abcdef', 3);
        yield 'UUID' => ['id 123e4567-e89b-12d3-a456-426614174000 done'];
        yield 'date' => ['on 2026-12-02 at 10:00'];
        yield 'date and time' => ['2026-12-02T10:11:12+01:00'];
        yield 'version' => ['v1.2.3-4 and 10.20.30-beta.1'];
        yield 'two ids' => ['project 123-456'];
        yield 'three ids' => ['project 123-456-789'];
        yield 'git SHA' => ['commit ' . substr($hash, 0, 40)];
        yield 'git SHA after a number' => ['commit 12' . substr($hash, 0, 40)];
        yield 'git SHA with a letter prefix' => ['rev-' . substr($hash, 0, 40)];
        yield 'SHA-256' => ['sha256:' . $hash . '0123456789abcdef'];
        yield 'number and a SHA-256' => ['5-' . $hash . '0123456789abcdef'];
        yield 'Kubernetes pod name' => ['pod job-queue-worker-7d9f8b6c5-x2x7p restarted'];
        yield 'Kubernetes job pod name' => ['pod import-123456-4567-ab12c'];
        yield 'trace id' => ['trace ' . str_repeat('ab12', 8)];
        yield 'traceparent' => ['00-' . str_repeat('ab12', 8) . '-' . str_repeat('cd34', 4) . '-01'];
        yield 'long digit run' => [str_repeat('1', 200) . '-' . str_repeat('2', 200)];
        yield 'token-shaped with 39 characters' => ['123-456-' . str_repeat('a', 39)];
        yield 'token-shaped with 41 characters' => ['123-456-' . str_repeat('a', 41)];
        yield 'Manage-shaped with 41 characters' => ['456-' . str_repeat('a', 41)];
        yield 'plain sentence' => ['The quick brown fox jumps over 13 lazy dogs - 2 times'];
    }

    #[DataProvider('keptProvider')]
    public function testKeepsWhatIsNoToken(string $text): void
    {
        self::assertSame($text, TokenRedactor::redact($text));
    }

    public function testFindsNoTokenInLetterRunsAroundDigits(): void
    {
        self::assertSame('a123-' . str_repeat('b', 40), TokenRedactor::redact('a123-' . str_repeat('b', 40)));
    }

    public function testRedactsALongTextQuickly(): void
    {
        $text = str_repeat('12345-67890 ' . str_repeat('9', 300) . ' ', 2000)
            . str_repeat('1-', 5000)
            . '77-' . self::SECRET;

        $start = hrtime(true);
        $redacted = TokenRedactor::redact($text);
        $milliseconds = (hrtime(true) - $start) / 1e6;

        self::assertStringEndsWith('[redacted]', $redacted);
        self::assertStringNotContainsString(self::SECRET, $redacted);
        self::assertLessThan(500, $milliseconds);
    }
}

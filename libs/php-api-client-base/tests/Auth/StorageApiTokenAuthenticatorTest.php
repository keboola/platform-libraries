<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Tests\Auth;

use Generator;
use GuzzleHttp\Psr7\Request;
use InvalidArgumentException;
use Keboola\ApiClientBase\Auth\StorageApiTokenAuthenticator;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class StorageApiTokenAuthenticatorTest extends TestCase
{
    public function testAddsStorageApiTokenHeader(): void
    {
        $authenticator = new StorageApiTokenAuthenticator('secret-token');
        $request = $authenticator(new Request('GET', 'https://example.test'));

        self::assertSame('secret-token', $request->getHeaderLine('X-StorageApi-Token'));
    }

    public function testRejectsEmptyToken(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Storage API token must not be empty');
        /** @phpstan-ignore-next-line argument.type — exercising the runtime guard */
        new StorageApiTokenAuthenticator('');
    }

    /**
     * @return Generator<string, array{token: string}>
     */
    public static function invalidTokenProvider(): Generator
    {
        yield 'single space' => ['token' => ' '];
        yield 'newline in token' => ['token' => "tok\n"];
        yield 'CRLF header injection attempt' => ['token' => "tok\r\nX-Injected: 1"];
        yield 'tab in token' => ['token' => "tok\ttok"];
        yield 'trailing space' => ['token' => 'tok '];
    }

    /**
     * @dataProvider invalidTokenProvider
     */
    public function testRejectsTokenWithWhitespaceOrControlCharacters(string $token): void
    {
        try {
            /** @phpstan-ignore-next-line argument.type — exercising the runtime guard */
            new StorageApiTokenAuthenticator($token);
            self::fail('Expected InvalidArgumentException to be thrown');
        } catch (InvalidArgumentException $e) {
            $expectedMessage = 'Storage API token must be a non-empty string of visible ASCII characters';
            self::assertSame($expectedMessage, $e->getMessage());
            // Additionally pin the redaction for tokens that are not part of the message itself.
            if (!str_contains($expectedMessage, $token)) {
                self::assertStringNotContainsString($token, $e->getMessage());
            }
        }
    }

    public function testDebugInfoRedactsToken(): void
    {
        $authenticator = new StorageApiTokenAuthenticator('secret-token');

        self::assertSame(['token' => '***'], $authenticator->__debugInfo());

        ob_start();
        var_dump($authenticator);
        $varDump = (string) ob_get_clean();
        self::assertStringNotContainsString('secret-token', $varDump);
        self::assertStringContainsString('***', $varDump);
    }

    public function testSerializeThrowsInsteadOfDumpingToken(): void
    {
        $authenticator = new StorageApiTokenAuthenticator('secret-token');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('StorageApiTokenAuthenticator cannot be serialized');
        serialize($authenticator);
    }
}

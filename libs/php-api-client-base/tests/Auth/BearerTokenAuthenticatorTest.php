<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Tests\Auth;

use Generator;
use GuzzleHttp\Psr7\Request;
use InvalidArgumentException;
use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class BearerTokenAuthenticatorTest extends TestCase
{
    public function testAddsAuthorizationAndProjectIdHeaders(): void
    {
        $authenticator = new BearerTokenAuthenticator('secret-token', '123');
        $request = $authenticator(new Request('GET', 'https://example.test'));

        self::assertSame('Bearer secret-token', $request->getHeaderLine('Authorization'));
        self::assertSame('123', $request->getHeaderLine('X-KBC-ProjectId'));
    }

    public function testOmitsProjectIdHeaderWhenNotProvided(): void
    {
        $authenticator = new BearerTokenAuthenticator('secret-token');
        $request = $authenticator(new Request('GET', 'https://example.test'));

        self::assertSame('Bearer secret-token', $request->getHeaderLine('Authorization'));
        self::assertFalse($request->hasHeader('X-KBC-ProjectId'));
    }

    public function testRejectsEmptyToken(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Bearer token must not be empty');
        /** @phpstan-ignore-next-line argument.type — exercising the runtime guard */
        new BearerTokenAuthenticator('');
    }

    public function testRejectsEmptyProjectId(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Project id must not be empty when provided');
        /** @phpstan-ignore-next-line argument.type — exercising the runtime guard */
        new BearerTokenAuthenticator('secret-token', '');
    }

    /**
     * @return Generator<string, array{token: string}>
     */
    public static function invalidTokenProvider(): Generator
    {
        yield 'single space' => ['token' => ' '];
        yield 'whitespace only' => ['token' => " \t "];
        yield 'newline in token' => ['token' => "tok\n"];
        yield 'CRLF header injection attempt' => ['token' => "tok\r\nX-Injected: 1"];
        yield 'tab in token' => ['token' => "tok\ttok"];
        yield 'trailing space' => ['token' => 'tok '];
        yield 'leading space' => ['token' => ' tok'];
    }

    /**
     * @dataProvider invalidTokenProvider
     */
    public function testRejectsTokenWithWhitespaceOrControlCharacters(string $token): void
    {
        try {
            /** @phpstan-ignore-next-line argument.type — exercising the runtime guard */
            new BearerTokenAuthenticator($token);
            self::fail('Expected InvalidArgumentException to be thrown');
        } catch (InvalidArgumentException $e) {
            // The message is a static string, so the token value can never leak into it.
            self::assertSame(
                'Bearer token must be a non-empty string of visible ASCII characters',
                $e->getMessage(),
            );
        }
    }

    /**
     * @dataProvider invalidTokenProvider
     */
    public function testRejectionMessageDoesNotContainToken(string $token): void
    {
        try {
            /** @phpstan-ignore-next-line argument.type — exercising the runtime guard */
            new BearerTokenAuthenticator($token);
            self::fail('Expected InvalidArgumentException to be thrown');
        } catch (InvalidArgumentException $e) {
            $expectedMessage = 'Bearer token must be a non-empty string of visible ASCII characters';
            // The message is a static string, so the token value can never leak into it.
            self::assertSame($expectedMessage, $e->getMessage());
            // Additionally pin the redaction for tokens that are not part of the message itself
            // (e.g. a bare ' ' or ' tok' would trivially match the message's own words).
            if (!str_contains($expectedMessage, $token)) {
                self::assertStringNotContainsString($token, $e->getMessage());
            }
        }
    }

    public function testRejectsProjectIdWithControlCharacters(): void
    {
        try {
            new BearerTokenAuthenticator('secret-token', "123\r\nX-Injected: 1");
            self::fail('Expected InvalidArgumentException to be thrown');
        } catch (InvalidArgumentException $e) {
            self::assertSame(
                'Project id must be a non-empty string of visible ASCII characters',
                $e->getMessage(),
            );
            self::assertStringNotContainsString("123\r\nX-Injected: 1", $e->getMessage());
        }
    }

    public function testDebugInfoRedactsToken(): void
    {
        $authenticator = new BearerTokenAuthenticator('secret-token', '123');

        self::assertSame(['token' => '***', 'projectId' => '123'], $authenticator->__debugInfo());

        ob_start();
        var_dump($authenticator);
        $varDump = (string) ob_get_clean();
        self::assertStringNotContainsString('secret-token', $varDump);
        self::assertStringContainsString('***', $varDump);

        ob_start();
        print_r($authenticator);
        $printR = (string) ob_get_clean();
        self::assertStringNotContainsString('secret-token', $printR);
    }

    public function testSerializeThrowsInsteadOfDumpingToken(): void
    {
        $authenticator = new BearerTokenAuthenticator('secret-token');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('BearerTokenAuthenticator cannot be serialized');
        serialize($authenticator);
    }
}

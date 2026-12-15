<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Tests\Auth;

use Generator;
use GuzzleHttp\Psr7\Request;
use InvalidArgumentException;
use Keboola\ApiClientBase\Auth\ManageApiTokenAuthenticator;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class ManageApiTokenAuthenticatorTest extends TestCase
{
    public function testAddsManageApiTokenHeader(): void
    {
        $authenticator = new ManageApiTokenAuthenticator('secret-token');
        $request = $authenticator(new Request('GET', 'https://example.test'));

        self::assertSame('secret-token', $request->getHeaderLine('X-KBC-ManageApiToken'));
    }

    public function testRejectsEmptyToken(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Manage API token must not be empty');
        /** @phpstan-ignore-next-line argument.type — exercising the runtime guard */
        new ManageApiTokenAuthenticator('');
    }

    /**
     * @return Generator<string, array{token: string}>
     */
    public static function invalidTokenProvider(): Generator
    {
        yield 'single space' => ['token' => ' '];
        yield 'newline in token' => ['token' => "tok\n"];
        yield 'CRLF header injection attempt' => ['token' => "tok\r\nX-Injected: 1"];
        yield 'trailing space' => ['token' => 'tok '];
    }

    /**
     * @dataProvider invalidTokenProvider
     */
    public function testRejectsTokenWithWhitespaceOrControlCharacters(string $token): void
    {
        try {
            /** @phpstan-ignore-next-line argument.type — exercising the runtime guard */
            new ManageApiTokenAuthenticator($token);
            self::fail('Expected InvalidArgumentException to be thrown');
        } catch (InvalidArgumentException $e) {
            $expectedMessage = 'Manage API token must be a non-empty string of visible ASCII characters';
            self::assertSame($expectedMessage, $e->getMessage());
            // Additionally pin the redaction for tokens that are not part of the message itself.
            if (!str_contains($expectedMessage, $token)) {
                self::assertStringNotContainsString($token, $e->getMessage());
            }
        }
    }

    public function testDebugInfoRedactsToken(): void
    {
        $authenticator = new ManageApiTokenAuthenticator('secret-token');

        self::assertSame(['token' => '***'], $authenticator->__debugInfo());

        ob_start();
        var_dump($authenticator);
        $varDump = (string) ob_get_clean();
        self::assertStringNotContainsString('secret-token', $varDump);
        self::assertStringContainsString('***', $varDump);
    }

    public function testSerializeThrowsInsteadOfDumpingToken(): void
    {
        $authenticator = new ManageApiTokenAuthenticator('secret-token');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('ManageApiTokenAuthenticator cannot be serialized');
        serialize($authenticator);
    }
}

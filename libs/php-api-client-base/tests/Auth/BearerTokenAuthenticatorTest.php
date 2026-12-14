<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Tests\Auth;

use GuzzleHttp\Psr7\Request;
use InvalidArgumentException;
use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use PHPUnit\Framework\TestCase;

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
}

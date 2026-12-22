<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Tests\Auth;

use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Middleware;
use GuzzleHttp\Psr7\Request;
use GuzzleHttp\Psr7\Response;
use Keboola\ApiClientBase\ApiClient;
use Keboola\ApiClientBase\ApiClientOptions;
use Keboola\ApiClientBase\Auth\BearerTokenProviderAuthenticator;
use Keboola\ApiClientBase\Exception\ClientException;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;

class BearerTokenProviderAuthenticatorTest extends TestCase
{
    public function testEveryAttemptSendsTheTokenTheProviderHoldsThen(): void
    {
        $issued = 0;
        $history = [];
        $client = $this->createClient(
            new BearerTokenProviderAuthenticator(
                static function () use (&$issued): string {
                    return 'token-' . ++$issued;
                },
                '123',
            ),
            [new Response(500), new Response(200), new Response(200)],
            $history,
        );

        $client->sendRequest(new Request('GET', 'first'));
        $client->sendRequest(new Request('GET', 'second'));

        /** @var list<array{request: RequestInterface}> $history */
        self::assertSame(
            ['Bearer token-1', 'Bearer token-2', 'Bearer token-3'],
            array_map(static fn(array $item) => $item['request']->getHeaderLine('Authorization'), $history),
        );
        self::assertSame('123', $history[0]['request']->getHeaderLine('X-KBC-ProjectId'));
    }

    public function testRefusedTokenIsNotInTheException(): void
    {
        $history = [];
        $client = $this->createClient(
            new BearerTokenProviderAuthenticator(static fn(): string => "refused-token\n"),
            [],
            $history,
        );

        $ignoreArgs = (string) ini_get('zend.exception_ignore_args');
        ini_set('zend.exception_ignore_args', '0');
        try {
            $client->sendRequest(new Request('GET', 'first'));
            self::fail('The token was accepted.');
        } catch (ClientException $e) {
            $arguments = [];
            for ($current = $e; $current !== null; $current = $current->getPrevious()) {
                self::assertStringNotContainsString('refused-token', $current->getMessage());
                foreach ($current->getTrace() as $frame) {
                    $arguments = array_merge($arguments, $frame['args'] ?? []);
                }
            }
        } finally {
            ini_set('zend.exception_ignore_args', $ignoreArgs);
        }

        self::assertNotEmpty($arguments);
        array_walk_recursive($arguments, static function ($argument): void {
            if (is_string($argument)) {
                self::assertStringNotContainsString('refused-token', $argument);
            }
        });
        self::assertSame([], $history);
    }

    public function testDumpDoesNotShowWhatTheProviderHolds(): void
    {
        $token = 'captured-token';
        $authenticator = new BearerTokenProviderAuthenticator(static fn(): string => $token);

        self::assertStringNotContainsString('captured-token', print_r($authenticator, true));
    }

    /**
     * @param list<Response> $responses
     * @param array<mixed> $history
     */
    private function createClient(
        BearerTokenProviderAuthenticator $authenticator,
        array $responses,
        array &$history,
    ): ApiClient {
        // history wraps the handler, so it records requests as authenticated
        $stack = HandlerStack::create(Middleware::history($history)(new MockHandler($responses)));

        return new ApiClient(
            'https://example.com',
            $authenticator,
            new ApiClientOptions(backoffMaxTries: 1, requestHandler: $stack),
        );
    }
}

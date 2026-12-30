<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Auth;

use Psr\Http\Message\RequestInterface;
use RuntimeException;
use SensitiveParameter;
use Webmozart\Assert\Assert;

final readonly class StorageApiTokenAuthenticator implements RequestAuthenticatorInterface
{
    public const HEADER = 'X-StorageApi-Token';

    /**
     * Visible ASCII only: a token containing whitespace or control characters would either be
     * rejected by psr7 `withHeader()` with the full token in the exception message, or smuggle
     * extra header lines (`tok\r\nX-Injected: 1`) into the request.
     */
    private const TOKEN_PATTERN = '/^[\x21-\x7E]+$/D';

    /**
     * @param non-empty-string $token
     */
    public function __construct(
        #[SensitiveParameter]
        private string $token,
    ) {
        Assert::stringNotEmpty($token, 'Storage API token must not be empty');
        // The assertion gets the match result only: its frame would keep a token argument in the trace.
        Assert::true(
            preg_match(self::TOKEN_PATTERN, $token) === 1,
            'Storage API token must be a non-empty string of visible ASCII characters',
        );
    }

    public function __invoke(RequestInterface $request): RequestInterface
    {
        return $request->withHeader(self::HEADER, $this->token);
    }

    /**
     * Never expose the raw token through var_dump()/print_r().
     *
     * @return array{token: string}
     */
    public function __debugInfo(): array
    {
        return [
            'token' => '***',
        ];
    }

    /**
     * The token must not end up in a serialized payload (cache, queue message, session).
     */
    public function __serialize(): array
    {
        throw new RuntimeException('StorageApiTokenAuthenticator cannot be serialized: it holds a secret token');
    }
}

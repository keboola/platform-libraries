<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Auth;

use Psr\Http\Message\RequestInterface;
use RuntimeException;
use SensitiveParameter;
use Webmozart\Assert\Assert;

/**
 * Authenticates with a bearer token (a session or programmatic access token)
 * via `Authorization: Bearer <token>`. When the project the call is made for is
 * known, its id is sent in `X-KBC-ProjectId` so the service can authorize the
 * request in that project's context.
 */
final readonly class BearerTokenAuthenticator implements RequestAuthenticatorInterface
{
    public const AUTHORIZATION_HEADER = 'Authorization';
    public const PROJECT_ID_HEADER = 'X-KBC-ProjectId';

    /**
     * Visible ASCII only: a token containing whitespace or control characters would either be
     * rejected by psr7 `withHeader()` with the full token in the exception message, or smuggle
     * extra header lines (`tok\r\nX-Injected: 1`) into the request.
     */
    private const TOKEN_PATTERN = '/^[\x21-\x7E]+$/D';

    /**
     * @param non-empty-string $token
     * @param non-empty-string|null $projectId
     */
    public function __construct(
        #[SensitiveParameter]
        private string $token,
        private ?string $projectId = null,
    ) {
        Assert::stringNotEmpty($token, 'Bearer token must not be empty');
        // The assertion gets the match result only: its frame would keep a token argument in the trace.
        Assert::true(
            preg_match(self::TOKEN_PATTERN, $token) === 1,
            'Bearer token must be a non-empty string of visible ASCII characters',
        );
        Assert::nullOrStringNotEmpty($projectId, 'Project id must not be empty when provided');
        if ($projectId !== null) {
            Assert::regex(
                $projectId,
                self::TOKEN_PATTERN,
                'Project id must be a non-empty string of visible ASCII characters',
            );
        }
    }

    /**
     * Never expose the raw token through var_dump()/print_r().
     *
     * @return array{token: string, projectId: string|null}
     */
    public function __debugInfo(): array
    {
        return [
            'token' => '***',
            'projectId' => $this->projectId,
        ];
    }

    /**
     * The token must not end up in a serialized payload (cache, queue message, session).
     */
    public function __serialize(): array
    {
        throw new RuntimeException('BearerTokenAuthenticator cannot be serialized: it holds a secret token');
    }

    public function __invoke(RequestInterface $request): RequestInterface
    {
        $request = $request->withHeader(self::AUTHORIZATION_HEADER, 'Bearer ' . $this->token);
        if ($this->projectId !== null) {
            $request = $request->withHeader(self::PROJECT_ID_HEADER, $this->projectId);
        }

        return $request;
    }
}

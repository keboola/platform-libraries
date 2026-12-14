<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Auth;

use Psr\Http\Message\RequestInterface;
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
     * @param non-empty-string $token
     * @param non-empty-string|null $projectId
     */
    public function __construct(
        #[SensitiveParameter]
        private string $token,
        private ?string $projectId = null,
    ) {
        Assert::stringNotEmpty($token, 'Bearer token must not be empty');
        Assert::nullOrStringNotEmpty($projectId, 'Project id must not be empty when provided');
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

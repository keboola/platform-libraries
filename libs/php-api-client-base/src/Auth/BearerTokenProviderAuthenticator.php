<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Auth;

use Closure;
use Psr\Http\Message\RequestInterface;

/**
 * {@see BearerTokenAuthenticator} for a bearer token that changes while the client lives, e.g. a
 * rotated ServiceAccount token during a long job. The provider is asked for the token on every
 * request, retries included.
 *
 * The provider returns the bare token, so one read from a file has to be trimmed. `ApiClient` logs
 * and rethrows the message of an exception the provider throws, so it must not contain the token.
 */
final readonly class BearerTokenProviderAuthenticator implements RequestAuthenticatorInterface
{
    /**
     * @param Closure(): non-empty-string $tokenProvider
     * @param non-empty-string|null $projectId
     */
    public function __construct(
        private Closure $tokenProvider,
        private ?string $projectId = null,
    ) {
    }

    /**
     * A dumped closure shows the variables it captured, which may hold the token.
     *
     * @return array{tokenProvider: string, projectId: string|null}
     */
    public function __debugInfo(): array
    {
        return [
            'tokenProvider' => '***',
            'projectId' => $this->projectId,
        ];
    }

    public function __invoke(RequestInterface $request): RequestInterface
    {
        $authenticator = new BearerTokenAuthenticator(($this->tokenProvider)(), $this->projectId);

        return $authenticator($request);
    }
}

<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken;

use Keboola\ApiBundle\Security\StorageApiToken\Assertion\HiddenSecret;
use Keboola\ApiBundle\Security\TokenInterface;
use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\ApiClientBase\Auth\StorageApiTokenAuthenticator as RawStorageTokenAuthenticator;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use LogicException;
use RuntimeException;
use SensitiveParameter;

class StorageApiToken extends BaseStorageApiToken implements TokenInterface
{
    /**
     * @param array<mixed> $tokenInfo Verified token detail (Storage `tokens/verify` payload;
     *     for bearer pass-on the payload Connection returns, incl. `callingCredential`)
     * @param int|null $verifiedProjectId Project id the bearer was verified against, taken from the
     *     request's `X-KBC-ProjectId` header on the pass-on path (programmatic bearers are not
     *     project-scoped on their own). Null on paths where the project comes from the token detail.
     */
    public function __construct(
        array $tokenInfo,
        #[SensitiveParameter] string $tokenValue,
        AuthType $tokenType,
        private readonly ?int $verifiedProjectId = null,
        private readonly ?HiddenSecret $receivedCredential = null,
    ) {
        parent::__construct($tokenInfo, $tokenValue, $tokenType);
    }

    public function eraseCredentials(): void
    {
    }

    public function getUserIdentifier(): string
    {
        /** @var non-empty-string $tokenId */
        $tokenId = $this->getTokenId();
        return $tokenId;
    }

    /**
     * Project id the request was authenticated in: the `X-KBC-ProjectId` header value on the
     * bearer pass-on path, otherwise the token owner's id from the verified token detail.
     */
    public function getProjectId(): string
    {
        return $this->verifiedProjectId !== null
            ? (string) $this->verifiedProjectId
            : parent::getProjectId();
    }

    public function getVerifiedProjectId(): ?int
    {
        return $this->verifiedProjectId;
    }

    /**
     * The calling credential Connection verified for a bearer pass-on token
     * (keboola/connection#10101), or null when the token detail carries none.
     *
     * @return array<mixed>|null
     */
    public function getCallingCredential(): ?array
    {
        $credential = $this->getTokenInfo()['callingCredential'] ?? null;
        return is_array($credential) ? $credential : null;
    }

    /**
     * The credential Connection is asked about when it decides what this request may do: what the client sent,
     * not a Storage token it was exchanged for, which may allow more. Null for the token of a pod, which is
     * never sent on. A secret.
     *
     * @param bool $renew whether an assertion near its end may be replaced first, which is a call of its own
     */
    public function getAuthzSubject(bool $renew = true): ?string
    {
        $subject = $this->receivedCredential?->reveal() ?? $this->getTokenValue();

        return $subject === '' || PodIdentity::isPodToken($subject) ? null : $subject;
    }

    /**
     * Outgoing-client helper: builds the request authenticator matching how this token itself was
     * authenticated — a {@see BearerTokenAuthenticator} (Authorization: Bearer + X-KBC-ProjectId)
     * for a bearer token, a raw `X-StorageApi-Token` authenticator for a legacy Storage token — so
     * service clients built from this token send the right scheme instead of re-sending a bearer
     * as a Storage token.
     */
    public function createRequestAuthenticator(): RequestAuthenticatorInterface
    {
        $tokenValue = $this->getTokenValue();
        assert($tokenValue !== '');
        $projectId = $this->getProjectId();
        assert($projectId !== '');

        return match ($this->getTokenType()) {
            AuthType::BEARER => new BearerTokenAuthenticator($tokenValue, $projectId),
            AuthType::STORAGE_TOKEN => new RawStorageTokenAuthenticator($tokenValue),
        };
    }

    /**
     * Loud guard for call sites that need a raw legacy Storage token string (to be sent as
     * `X-StorageApi-Token`): a token authenticated as a bearer must never be passed there, so this
     * fails loudly instead of silently sending the bearer value as a Storage token.
     */
    public function getStorageTokenValue(): string
    {
        if ($this->getTokenType() === AuthType::BEARER) {
            throw new LogicException(
                'This token was authenticated as a bearer (AuthType::BEARER) and must not be sent as a raw'
                . ' Storage API token (X-StorageApi-Token). Use createRequestAuthenticator() to build an'
                . ' outgoing authenticator with the bearer scheme instead.',
            );
        }

        return $this->getTokenValue();
    }

    /**
     * Never expose the raw token value (a `kbc_at_*`/`kbc_pat_*` bearer or a legacy Storage token)
     * through var_dump()/print_r() — profiler dumps and logs included.
     *
     * @return array<string, mixed>
     */
    public function __debugInfo(): array
    {
        return [
            'tokenInfo' => $this->getTokenInfo(),
            'tokenValue' => '***',
            'tokenType' => $this->getTokenType(),
            'verifiedProjectId' => $this->verifiedProjectId,
        ];
    }

    /**
     * The token value must not end up in a serialized payload (cache, queue message, session dump).
     */
    public function __serialize(): array
    {
        throw new RuntimeException('StorageApiToken cannot be serialized: it holds a secret token value');
    }
}

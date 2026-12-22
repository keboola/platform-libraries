<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\StorageApiBranch\Factory\AuthType;

/**
 * The token of a request that works with an assertion: a bearer whose value is the assertion.
 */
class AssertionStorageApiToken extends StorageApiToken
{
    /**
     * @param array<mixed> $tokenInfo
     */
    public function __construct(
        array $tokenInfo,
        private readonly AssertionCredential $credential,
    ) {
        parent::__construct($tokenInfo, $credential->current(), AuthType::BEARER, $credential->projectId);
    }

    /**
     * The current assertion; reading it may renew it. Read it again for every outgoing call and do not
     * store it: it lives minutes.
     */
    public function getTokenValue(): string
    {
        return $this->credential->current();
    }

    public function getCredential(): AssertionCredential
    {
        return $this->credential;
    }

    /**
     * Adds the sender's identity too, which a receiver of an assertion requires.
     */
    public function createRequestAuthenticator(): RequestAuthenticatorInterface
    {
        return $this->credential;
    }
}

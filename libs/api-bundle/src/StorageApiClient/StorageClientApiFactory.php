<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\StorageApiClient;

use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionStorageApiToken;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Symfony\Component\HttpFoundation\Request;

class StorageClientApiFactory
{
    public function __construct(
        private readonly StorageClientRequestFactory $storageClientRequestFactory,
        private readonly Request $request,
        private readonly StorageApiToken $token,
    ) {
    }

    public function createClientWrapper(?ClientOptions $clientOptions = null): ClientWrapper
    {
        if ($this->token instanceof AssertionStorageApiToken) {
            return $this->storageClientRequestFactory->createAssertionClientWrapper(
                $this->token->getCredential(),
                $this->request,
                $clientOptions,
            );
        }

        return $this->storageClientRequestFactory->createClientWrapper(
            $this->token->getTokenValue(),
            $this->token->getTokenType(),
            $this->request,
            $clientOptions,
        );
    }
}

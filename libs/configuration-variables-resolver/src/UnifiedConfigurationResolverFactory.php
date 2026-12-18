<?php

declare(strict_types=1);

namespace Keboola\ConfigurationVariablesResolver;

use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\ServiceClient\ServiceClient;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken;
use Keboola\VaultApiClient\Variables\VariablesApiClient;
use Psr\Log\LoggerInterface;

class UnifiedConfigurationResolverFactory
{
    public function __construct(
        private readonly ServiceClient $serviceClient,
        private readonly VaultVariablesApiClientConfiguration $vaultVariablesApiClientConfiguration,
        private readonly LoggerInterface $logger,
    ) {
    }

    /**
     * Creates a new instance of UnifiedConfigurationResolver.
     */
    public function createResolver(
        ClientWrapper $clientWrapper,
        ?string $variableValuesId = null,
        ?array $variableValuesData = null,
    ): UnifiedConfigurationResolver {
        $config = $this->vaultVariablesApiClientConfiguration;
        $vaultVariablesApiClient = new VariablesApiClient(
            baseUrl: $this->serviceClient->getVaultUrl(),
            token: $this->createVaultAuthenticator($clientWrapper->getToken()),
            logger: $this->logger,
            backoffMaxTries: $config->backoffMaxTries,
            userAgent: 'Keboola Vault PHP Client' . ($config->userAgent !== null ? ' - ' . $config->userAgent : ''),
        );

        $sharedCodeResolver = new SharedCodeResolver($clientWrapper, $this->logger);
        $variablesResolver = VariablesResolver::create(
            $clientWrapper,
            $vaultVariablesApiClient,
            $this->logger,
        );

        $branchId = $clientWrapper->getBranchId();
        assert($branchId !== '');

        return new UnifiedConfigurationResolver(
            $sharedCodeResolver,
            $variablesResolver,
            $branchId,
            $variableValuesId === '' ? null : $variableValuesId,
            $variableValuesData,
        );
    }

    /**
     * Vault must see the credential the caller authenticated with: a bearer token is sent as
     * `Authorization: Bearer` together with the project id, a Storage token as `X-StorageApi-Token`.
     *
     * @return non-empty-string|RequestAuthenticatorInterface
     */
    private function createVaultAuthenticator(StorageApiToken $token): string|RequestAuthenticatorInterface
    {
        $tokenValue = $token->getTokenValue();
        assert($tokenValue !== '');

        if ($token->getTokenType() === AuthType::BEARER) {
            $projectId = $token->getProjectId();
            assert($projectId !== '');

            return new BearerTokenAuthenticator($tokenValue, $projectId);
        }

        return $tokenValue;
    }
}

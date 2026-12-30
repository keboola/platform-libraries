<?php

declare(strict_types=1);

namespace Keboola\ConfigurationVariablesResolver;

use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\ApiClientBase\Auth\StorageApiTokenAuthenticator;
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
     *
     * @param ?RequestAuthenticatorInterface $vaultAuthenticator credential for vault requests in place of
     *     the client wrapper's token. It does not apply to the Storage API reads of the client wrapper.
     *     The vault client logs and rethrows what the authenticator throws, so its exception message must
     *     not contain the token.
     */
    public function createResolver(
        ClientWrapper $clientWrapper,
        ?string $variableValuesId = null,
        ?array $variableValuesData = null,
        ?RequestAuthenticatorInterface $vaultAuthenticator = null,
    ): UnifiedConfigurationResolver {
        $config = $this->vaultVariablesApiClientConfiguration;
        $vaultVariablesApiClient = new VariablesApiClient(
            baseUrl: $this->serviceClient->getVaultUrl(),
            token: $vaultAuthenticator ?? $this->createVaultAuthenticator($clientWrapper->getToken()),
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
     */
    private function createVaultAuthenticator(StorageApiToken $token): RequestAuthenticatorInterface
    {
        $tokenValue = $token->getTokenValue();
        assert($tokenValue !== '');

        return match ($token->getTokenType()) {
            AuthType::BEARER => new BearerTokenAuthenticator($tokenValue, $this->getProjectId($token)),
            AuthType::STORAGE_TOKEN => new StorageApiTokenAuthenticator($tokenValue),
        };
    }

    /**
     * @return non-empty-string
     */
    private function getProjectId(StorageApiToken $token): string
    {
        $projectId = $token->getProjectId();
        assert($projectId !== '');

        return $projectId;
    }
}

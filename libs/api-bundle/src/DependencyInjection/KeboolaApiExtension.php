<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\DependencyInjection;

use Closure;
use Keboola\ApiBundle\Attribute\ApplicationTokenAuth;
use Keboola\ApiBundle\Attribute\StorageApiTokenAuth;
use Keboola\ApiBundle\Security\ApplicationToken\ApplicationTokenAuthenticator;
use Keboola\ApiBundle\Security\ApplicationToken\ManageApiClientFactory;
use Keboola\ApiBundle\Security\Authz\AuthzClientFactory;
use Keboola\ApiBundle\Security\Authz\HttpAuthzCheckClient;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionExchangerInterface;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTokenFactory;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\HttpAssertionExchanger;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenAuthenticator;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenFactory;
use Keboola\ApiBundle\StorageApiClient\StorageClientApiFactoryResolver;
use Keboola\ApiBundle\StorageApiClient\StorageClientRequestFactory;
use Keboola\ApiClientBase\Auth\KeboolaServiceAccountAuthenticator;
use Keboola\ManageApi\Client as ManageApiClient;
use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\ServiceClient\ServiceClient;
use Keboola\ServiceClient\ServiceDnsType;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Symfony\Component\Config\FileLocator;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Loader\PhpFileLoader;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\HttpKernel\DependencyInjection\Extension;
use Symfony\Component\Security\Core\Authentication\Token\Storage\TokenStorageInterface;

/**
 * @phpstan-type ProcessedConfig array{
 *     app_name: mixed,
 *     pass_on_bearer_enabled: bool,
 *     default_service_dns_type: string,
 *     assertion_enabled: bool,
 *     assertion_pods_enabled: bool,
 *     assertion_refuse_pods: bool,
 *     assertion_purpose: ?string,
 *     assertion_renew_before_expiry: int,
 *     assertion_exchange_timeout: int,
 *     assertion_exchange_deadline: int,
 *     authz_check_enabled: bool|int|string|null,
 *     authz_check_timeout: float|string,
 *     authz_check_compare_timeout: float|string,
 *     storage_client_options?: array<string, mixed>,
 *     auth: array{client_options: array{backoff_max_tries: int}},
 * }
 */
class KeboolaApiExtension extends Extension
{
    /**
     * Service id of the Manage API client used to exchange Connection programmatic tokens for
     * legacy Storage tokens. Exposed so functional tests can swap it for a mock.
     */
    public const STORAGE_TOKEN_RESOLVER_CLIENT_ID = 'keboola.api_bundle.storage_token_resolver_client';

    /** The client a PermissionChecker asks Connection with, or null while the switch is off. */
    public const AUTHZ_CLIENT_ID = 'keboola.api_bundle.authz_client';

    /**
     * Retry cap for the authentication clients only, deliberately low so authentication fails fast.
     *
     * Failing fast is safe here in a way it is not for application calls: a request that is still
     * being authenticated has not been handled yet, so nothing is in progress and no work is lost.
     * The client can simply retry. Holding a worker through a long retry ladder buys nothing and
     * risks wedging the whole pool.
     */
    public const DEFAULT_AUTH_BACKOFF_MAX_TRIES = 3;

    /** An assertion lives 5 minutes and is renewed after 4. */
    public const DEFAULT_ASSERTION_RENEW_BEFORE_EXPIRY = 60;

    /** Seconds one exchange attempt may take; it is a small call that holds the incoming request. */
    public const DEFAULT_ASSERTION_EXCHANGE_TIMEOUT = 30;
    /** Below the request timeout of a usual ingress, which is 60 seconds. */
    public const DEFAULT_ASSERTION_EXCHANGE_DEADLINE = 45;

    /** Seconds one attempt may take to decide a request. */
    public const DEFAULT_AUTHZ_CHECK_TIMEOUT = 5.0;
    /**
     * Seconds a call made only for comparison may hold a request: several times what a healthy internal call
     * takes, and short enough not to be felt when Connection is slow.
     */
    public const DEFAULT_AUTHZ_CHECK_COMPARE_TIMEOUT = 0.5;

    /** Service id of the identity this service proves itself with to Connection. */
    public const SERVICE_IDENTITY_ID = 'keboola.api_bundle.auth.service_identity';

    /** Service id of the `Closure(): int` that dates assertions. */
    public const CLOCK_ID = 'keboola.api_bundle.auth.clock';

    public const AUTH_STORAGE_CLIENT_OPTIONS_ID = 'keboola.api_bundle.auth.storage_client_options';
    public const AUTH_MANAGE_CLIENT_FACTORY_ID = 'keboola.api_bundle.auth.manage_client_factory';

    /**
     * Service id of the base Storage {@see ClientOptions} shared by token verification and the
     * controller-facing Storage client, so both use identical Connection URL / logger / options.
     */
    private const STORAGE_CLIENT_BASE_OPTIONS_ID = 'keboola.api_bundle.storage_client_base_options';

    /**
     * Path to the projected Kubernetes ServiceAccount token (audience keboola-connection) the
     * resolver client authenticates with. Infra mounts it at this fixed path on every stack.
     */
    private const SERVICE_ACCOUNT_TOKEN_PATH = '/var/run/secrets/connection.keboola.com/serviceaccount/token';

    public function load(array $configs, ContainerBuilder $container): void
    {
        $loader = new PhpFileLoader($container, new FileLocator(__DIR__ . '/../Resources/config'));
        $loader->load('api_bundle.php');

        $configuration = new Configuration();
        /** @var ProcessedConfig $config */
        $config = $this->processConfiguration($configuration, $configs);

        $config['app_name'] = $container->resolveEnvPlaceholders($config['app_name'], true);

        $defaultServiceDnsType = $container->resolveEnvPlaceholders($config['default_service_dns_type'], true);
        assert(is_string($defaultServiceDnsType) || $defaultServiceDnsType instanceof ServiceDnsType);
        $container->setParameter('keboola_api_bundle.default_service_dns_type', $defaultServiceDnsType);

        $authBackoffMaxTries = $config['auth']['client_options']['backoff_max_tries'];

        // Consumer-facing factory, autowired by consumers for their own privileged Manage calls.
        // It deliberately carries no retry cap, so it keeps ManageApiClient's own default and
        // upgrading changes nothing for them.
        $container->register(ManageApiClientFactory::class)
            ->setArgument('$appName', $config['app_name'])
            ->setArgument('$serviceClient', new Reference(ServiceClient::class))
        ;

        // Separate instance for the clients that authenticate a request - #[ApplicationTokenAuth]
        // and the Storage token exchange resolver - so the auth cap never reaches a consumer's own
        // Manage calls. Anything stubbing authentication in a functional test must replace THIS id;
        // see AuthenticatorTestTrait.
        $container->register(self::AUTH_MANAGE_CLIENT_FACTORY_ID, ManageApiClientFactory::class)
            ->setArgument('$appName', $config['app_name'])
            ->setArgument('$serviceClient', new Reference(ServiceClient::class))
            ->setArgument('$backoffMaxTries', $authBackoffMaxTries)
        ;

        $container->getDefinition('keboola.api_bundle.security.attribute_authenticator')
            ->setArgument(2, $config['assertion_enabled'])
            ->setArgument(3, $config['assertion_pods_enabled']);

        $authenticators = [];
        $this->setupStorageApiAuthenticator(
            $container,
            $config,
            $authenticators,
            $authBackoffMaxTries,
        );
        $this->setupApplicationTokenAuthenticator($container, $authenticators);

        $container->getDefinition('keboola.api_bundle.security.authenticators_locator')
            ->setArguments([
                $authenticators,
            ])
        ;
    }

    /**
     * @param ProcessedConfig $config
     */
    private function setupStorageApiAuthenticator(
        ContainerBuilder $container,
        array $config,
        array &$authenticators,
        int $authBackoffMaxTries,
    ): void {
        if (!class_exists(ClientWrapper::class)) {
            return;
        }

        // Base Storage ClientOptions used by StorageClientRequestFactory, which is the single Storage
        // ClientWrapper builder — shared by token verification and, via StorageClientApiFactory, the
        // controller-facing client — so both use the same Connection URL / logger / user agent / tuned
        // options. Connection URL comes from the ServiceClient; consumers tune it through the
        // storage_client_options node.
        $connectionUrl = (new Definition())
            ->setFactory([new Reference(ServiceClient::class), 'getConnectionServiceUrl']);

        $baseClientOptions = (new Definition(ClientOptions::class))
            ->setArgument('$url', $connectionUrl)
            ->setArgument('$logger', new Reference('logger'))
            ->setArgument('$userAgent', $config['app_name']);

        $storageClientOptions = $config['storage_client_options'] ?? [];
        $this->applyStorageClientOptions($baseClientOptions, $storageClientOptions);

        $container->setDefinition(self::STORAGE_CLIENT_BASE_OPTIONS_ID, $baseClientOptions);

        // Manage API client that exchanges programmatic tokens for legacy Storage tokens. It
        // authenticates with the service's projected Kubernetes ServiceAccount JWT (read per
        // request) and calls Connection over the ServiceClient's default DNS.
        $container->register(self::STORAGE_TOKEN_RESOLVER_CLIENT_ID, ManageApiClient::class)
            ->setFactory([
                new Reference(self::AUTH_MANAGE_CLIENT_FACTORY_ID),
                'getClientForServiceAccountTokenPath',
            ])
            ->setArguments([self::SERVICE_ACCOUNT_TOKEN_PATH])
        ;

        $requestFactory = $container->register(StorageClientRequestFactory::class)
            ->setArgument('$baseClientOptions', new Reference(self::STORAGE_CLIENT_BASE_OPTIONS_ID));

        // Optional run id generator: a consumer-registered Closure(ClientOptions): string service.
        // Grouped under storage_client_options for config cohesion but wired to the factory (not
        // merged into ClientOptions, which no longer carries a generator in branch-wrapper 7.0).
        if (isset($storageClientOptions['run_id_generator'])) {
            $runIdGenerator = $storageClientOptions['run_id_generator'];
            assert(is_string($runIdGenerator));
            $requestFactory->setArgument('$runIdGenerator', new Reference($runIdGenerator));
        }

        $tokenFactory = $container->register(StorageApiTokenFactory::class)
            ->setArgument('$clientFactory', new Reference(StorageClientRequestFactory::class))
            ->setArgument('$resolverClient', new Reference(self::STORAGE_TOKEN_RESOLVER_CLIENT_ID))
            ->setArgument('$logger', new Reference('logger'))
        ;

        // Merged on top of the base options for token verification only, leaving the
        // controller-facing client on whatever storage_client_options chose.
        $container->register(self::AUTH_STORAGE_CLIENT_OPTIONS_ID, ClientOptions::class)
            ->setArgument('$backoffMaxTries', $authBackoffMaxTries)
            ->setArgument('$retryOnMaintenance', false);
        $tokenFactory->setArgument(
            '$authClientOptions',
            new Reference(self::AUTH_STORAGE_CLIENT_OPTIONS_ID),
        );

        $this->setupAssertions($container, $config, $connectionUrl, $authBackoffMaxTries);
        $this->setupAuthzCheck($container, $config, $connectionUrl);

        $container->register(StorageApiTokenAuthenticator::class)
            ->setArgument('$tokenFactory', new Reference(StorageApiTokenFactory::class))
            ->setArgument('$passOnBearerEnabled', $config['pass_on_bearer_enabled'])
            ->setArgument('$assertionTokenFactory', new Reference(AssertionTokenFactory::class))
            ->setArgument('$assertionEnabled', $config['assertion_enabled'])
            ->setArgument('$assertionPodsEnabled', $config['assertion_pods_enabled'])
            ->setArgument('$assertionRefusePods', $config['assertion_refuse_pods'])
        ;
        $authenticators[StorageApiTokenAuth::class] = new Reference(StorageApiTokenAuthenticator::class);

        // StorageClientApiFactory controller-argument value resolver. It builds each per-request
        // factory around the shared StorageClientRequestFactory, so controllers get the same base
        // options as token verification.
        $container->register(StorageClientApiFactoryResolver::class)
            ->setArgument('$storageClientRequestFactory', new Reference(StorageClientRequestFactory::class))
            ->setArgument('$tokenStorage', new Reference(TokenStorageInterface::class))
            ->addTag('controller.argument_value_resolver')
        ;
    }

    /**
     * @param ProcessedConfig $config
     */
    private function setupAssertions(
        ContainerBuilder $container,
        array $config,
        Definition $connectionUrl,
        int $authBackoffMaxTries,
    ): void {
        $container->register(self::SERVICE_IDENTITY_ID, KeboolaServiceAccountAuthenticator::class)
            ->setArguments([self::SERVICE_ACCOUNT_TOKEN_PATH]);

        // Public so that AuthenticatorTestTrait can replace it.
        $container->register(AssertionExchangerInterface::class, HttpAssertionExchanger::class)
            ->setPublic(true)
            ->setArgument('$connectionUrl', $connectionUrl)
            ->setArgument('$serviceIdentity', new Reference(self::SERVICE_IDENTITY_ID))
            ->setArgument('$userAgent', $config['app_name'])
            ->setArgument('$backoffMaxTries', $authBackoffMaxTries)
            ->setArgument('$timeout', $config['assertion_exchange_timeout'])
            ->setArgument('$deadline', $config['assertion_exchange_deadline'])
            ->setArgument('$logger', new Reference('logger'));

        $container->register(self::CLOCK_ID, Closure::class)
            ->setFactory([Closure::class, 'fromCallable'])
            ->setArguments(['time']);

        $container->register(AssertionTokenFactory::class)
            ->setArgument('$exchanger', new Reference(AssertionExchangerInterface::class))
            ->setArgument('$tokenFactory', new Reference(StorageApiTokenFactory::class))
            ->setArgument('$manageApiClientFactory', new Reference(self::AUTH_MANAGE_CLIENT_FACTORY_ID))
            ->setArgument('$serviceIdentity', new Reference(self::SERVICE_IDENTITY_ID))
            ->setArgument('$logger', new Reference('logger'))
            ->setArgument('$purpose', $config['assertion_purpose'])
            ->setArgument('$renewBeforeExpiry', $config['assertion_renew_before_expiry'])
            ->setArgument('$clock', new Reference(self::CLOCK_ID));
    }

    /**
     * Gives the PermissionChecker a client of Connection. With the switch from an environment variable the
     * decision is made when the checker is built.
     *
     * @param ProcessedConfig $config
     */
    private function setupAuthzCheck(ContainerBuilder $container, array $config, Definition $connectionUrl): void
    {
        $enabled = $config['authz_check_enabled'];
        if (is_string($enabled)) {
            $enabled = $this->readSwitch($container, $enabled);
        }
        // A string is an environment variable, read when the checker is built. Anything else is known now.
        if (!is_string($enabled) && !AuthzClientFactory::isEnabled($enabled)) {
            return;
        }

        $container->register(HttpAuthzCheckClient::class)
            ->setArgument('$connectionUrl', $connectionUrl)
            ->setArgument('$serviceIdentity', new Reference(self::SERVICE_IDENTITY_ID))
            ->setArgument('$requestStack', new Reference('request_stack'))
            ->setArgument('$userAgent', $config['app_name'])
            ->setArgument('$timeout', $config['authz_check_timeout'])
            ->setArgument('$compareTimeout', $config['authz_check_compare_timeout'])
            ->setArgument('$logger', new Reference('logger'));

        // AuthzCheckPass gives this to every PermissionChecker of the container.
        $container->register(self::AUTHZ_CLIENT_ID, AuthzClientInterface::class)
            ->setFactory([AuthzClientFactory::class, 'create'])
            ->setArguments([$enabled, new Reference(HttpAuthzCheckClient::class)]);
    }

    /**
     * The `bool` processor of Symfony reads a typo as false, so it is taken out of the variable and
     * {@see AuthzClientFactory} reads the value. A value written into the configuration is read now.
     */
    private function readSwitch(ContainerBuilder $container, string $value): bool|string
    {
        $expression = $container->resolveEnvPlaceholders($value);
        assert(is_string($expression));
        if (preg_match('/^%env\((?:bool:)?(.+)\)%$/', $expression, $matches) === 1) {
            return sprintf('%%env(%s)%%', $matches[1]);
        }

        return AuthzClientFactory::isEnabled($value);
    }

    /**
     * Merge consumer-configured Storage ClientOptions onto the bundle-built base definition.
     *
     * @param array<array-key, mixed> $options
     */
    private function applyStorageClientOptions(Definition $baseClientOptions, array $options): void
    {
        if (isset($options['service'])) {
            // Merge the referenced ClientOptions' non-null values on top at instantiation.
            $service = $options['service'];
            assert(is_string($service));
            $baseClientOptions->addMethodCall('addValuesFrom', [new Reference($service)]);
            return;
        }

        $scalarArgs = [
            'backoff_max_tries' => '$backoffMaxTries',
            'aws_retries' => '$awsRetries',
            'aws_debug' => '$awsDebug',
            'retry_on_maintenance' => '$retryOnMaintenance',
            'use_branch_storage' => '$useBranchStorage',
            'user_agent' => '$userAgent',
        ];
        foreach ($scalarArgs as $key => $arg) {
            if (isset($options[$key])) {
                $baseClientOptions->setArgument($arg, $options[$key]);
            }
        }

        // logger is a service id → reference, overriding the default @logger.
        if (isset($options['logger'])) {
            $logger = $options['logger'];
            assert(is_string($logger));
            $baseClientOptions->setArgument('$logger', new Reference($logger));
        }
    }

    private function setupApplicationTokenAuthenticator(
        ContainerBuilder $container,
        array &$authenticators,
    ): void {
        $container->register(ApplicationTokenAuthenticator::class)
            ->setArgument('$manageApiClientFactory', new Reference(self::AUTH_MANAGE_CLIENT_FACTORY_ID))
        ;

        $authenticators[ApplicationTokenAuth::class] = new Reference(
            ApplicationTokenAuthenticator::class,
        );
    }
}

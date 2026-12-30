<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\DependencyInjection;

use Keboola\ServiceClient\ServiceDnsType;
use Symfony\Component\Config\Definition\Builder\TreeBuilder;
use Symfony\Component\Config\Definition\ConfigurationInterface;

class Configuration implements ConfigurationInterface
{
    public function getConfigTreeBuilder(): TreeBuilder
    {
        $treeBuilder = new TreeBuilder('keboola_api');

        $treeBuilder->getRootNode()
            ->children()
                ->booleanNode('pass_on_bearer_enabled')
                    ->isRequired()
                    ->info(
                        'Service-wide switch of the bearer pass-on auth way. Off: a route marked '
                        . '#[StorageApiTokenAuth(passOnBearer: true)] exchanges a programmatic token for a '
                        . 'legacy Storage token. On: it passes the bearer on. No default; read once at boot '
                        . '(e.g. "%env(bool:KEBOOLA_API_PASS_ON_BEARER_ENABLED)%").',
                    )
                ->end()
                ->booleanNode('assertion_enabled')
                    ->defaultFalse()
                    ->info(
                        'Exchange every credential from outside the platform for an assertion and work only '
                        . 'with the assertion. Takes precedence over pass_on_bearer_enabled.',
                    )
                ->end()
                ->booleanNode('assertion_pods_enabled')
                    ->defaultFalse()
                    ->info(
                        'Exchange the token of a data app pod for an assertion. Every other credential is handled '
                        . 'as with the switch off. assertion_enabled includes it.',
                    )
                ->end()
                ->booleanNode('assertion_refuse_pods')
                    ->defaultFalse()
                    ->info(
                        'Refuse the token of every pod, whatever assertion_enabled says, for a service which apps '
                        . 'must not use. Cannot be on together with assertion_pods_enabled.',
                    )
                ->end()
                ->scalarNode('assertion_purpose')
                    ->defaultNull()
                    ->info('Which entry service this is (AssertionPurpose). Required while an assertion switch is on.')
                ->end()
                ->integerNode('assertion_renew_before_expiry')
                    ->min(0)
                    ->defaultValue(KeboolaApiExtension::DEFAULT_ASSERTION_RENEW_BEFORE_EXPIRY)
                    ->info('Seconds before expiry at which a long request gets a new assertion.')
                ->end()
                ->integerNode('assertion_exchange_timeout')
                    ->min(1)
                    ->defaultValue(KeboolaApiExtension::DEFAULT_ASSERTION_EXCHANGE_TIMEOUT)
                    ->info('Seconds one assertion exchange attempt may take.')
                ->end()
                ->integerNode('assertion_exchange_deadline')
                    ->min(1)
                    ->defaultValue(KeboolaApiExtension::DEFAULT_ASSERTION_EXCHANGE_DEADLINE)
                    ->info('Seconds one assertion exchange may take over all its attempts.')
                ->end()
                // Not a boolean node: the value of an environment variable has to arrive as it is written.
                ->scalarNode('authz_check_enabled')
                    ->defaultFalse()
                    ->info(
                        'Let the PermissionChecker ask Connection in projects past the legacy stage. Off: the rule '
                        . 'of each check decides. The service needs the right to ask in Connection.',
                    )
                ->end()
                ->floatNode('authz_check_timeout')
                    ->min(0.1)
                    ->defaultValue(KeboolaApiExtension::DEFAULT_AUTHZ_CHECK_TIMEOUT)
                    ->info('Seconds one attempt may take when the answer decides.')
                ->end()
                ->floatNode('authz_check_compare_timeout')
                    ->min(0.05)
                    ->defaultValue(KeboolaApiExtension::DEFAULT_AUTHZ_CHECK_COMPARE_TIMEOUT)
                    ->info(
                        'Seconds the call may take when the answer is only compared with the rule. The request '
                        . 'of the client waits for it.',
                    )
                ->end()
                ->scalarNode('app_name')
                    ->cannotBeEmpty()
                    ->defaultValue('%app_name%')
                ->end()
                ->enumNode('default_service_dns_type')
                    ->cannotBeEmpty()
                    ->values(array_map(fn(ServiceDnsType $v) => $v->value, ServiceDnsType::cases()))
                    ->defaultValue(ServiceDnsType::PUBLIC->value)
                ->end()
                ->arrayNode('auth')
                    ->addDefaultsIfNotSet()
                    ->info(
                        'Options for the clients that authenticate requests: Storage token '
                        . 'verification and Manage token exchange/verification.',
                    )
                    ->children()
                        ->arrayNode('client_options')
                            ->addDefaultsIfNotSet()
                            ->children()
                                ->integerNode('backoff_max_tries')
                                    ->min(0)
                                    ->defaultValue(KeboolaApiExtension::DEFAULT_AUTH_BACKOFF_MAX_TRIES)
                                    ->info(
                                        'Retry cap for authentication calls only, layered on top of '
                                        . 'storage_client_options; 0 disables retries.',
                                    )
                                ->end()
                            ->end()
                        ->end()
                    ->end()
                ->end()
                ->arrayNode('storage_client_options')
                    ->info(
                        'Extra ClientOptions for the Storage API client factory: '
                        . 'a service id (string) OR individual options.',
                    )
                    ->beforeNormalization()
                        ->ifString()
                        ->then(fn(string $v) => ['service' => $v])
                    ->end()
                    ->children()
                        ->scalarNode('service')
                            ->cannotBeEmpty()
                            ->info('Service id of a ClientOptions instance merged onto the base options.')
                        ->end()
                        ->integerNode('backoff_max_tries')
                            ->min(0)
                            ->info(
                                'Storage API retry cap for the controller-facing client; 0 disables '
                                . 'retries. Unset leaves the Storage client on its own default of 11.',
                            )
                        ->end()
                        ->integerNode('aws_retries')->min(0)->end()
                        ->booleanNode('aws_debug')->end()
                        ->booleanNode('retry_on_maintenance')->end()
                        ->booleanNode('use_branch_storage')->end()
                        ->scalarNode('user_agent')
                            ->cannotBeEmpty()
                            ->info('Override the Storage client user agent (defaults to app_name).')
                        ->end()
                        ->scalarNode('logger')
                            ->cannotBeEmpty()
                            ->info('Service id of a PSR LoggerInterface to use instead of the default @logger.')
                        ->end()
                        ->scalarNode('run_id_generator')
                            ->cannotBeEmpty()
                            ->info(
                                'Service id of a Closure(ClientOptions): string that generates the Storage '
                                . 'run id when the request carries no X-KBC-RunId header (unset falls back to '
                                . 'uniqid("run-")). Not merged into ClientOptions - it is passed to the Storage '
                                . 'client factory - so it may accompany either the service or individual-options '
                                . 'form.',
                            )
                        ->end()
                    ->end()
                    ->validate()
                        // run_id_generator is not a ClientOptions value, so exclude it from the
                        // service-vs-individual-options exclusivity check.
                        ->ifTrue(fn(array $v) => isset($v['service'])
                            && count(array_diff_key($v, ['run_id_generator' => null])) > 1)
                        ->thenInvalid(
                            'storage_client_options: use either a service reference (string) '
                            . 'or individual options, not both.',
                        )
                    ->end()
                ->end()
            ->end()
            ->validate()
                // An env placeholder is checked when the authenticator is created.
                ->ifTrue(fn(array $v) => $v['assertion_enabled'] === true && $v['assertion_purpose'] === null)
                ->thenInvalid('assertion_purpose is required when assertion_enabled is true.')
            ->end()
            ->validate()
                ->ifTrue(fn(array $v) => $v['assertion_pods_enabled'] === true && $v['assertion_purpose'] === null)
                ->thenInvalid('assertion_purpose is required when assertion_pods_enabled is true.')
            ->end()
            ->validate()
                ->ifTrue(
                    fn(array $v) => $v['assertion_pods_enabled'] === true && $v['assertion_refuse_pods'] === true,
                )
                ->thenInvalid('assertion_pods_enabled and assertion_refuse_pods cannot both be true.')
            ->end()
        ;

        return $treeBuilder;
    }
}

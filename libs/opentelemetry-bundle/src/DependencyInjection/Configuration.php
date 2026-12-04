<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection;

use Keboola\OpenTelemetryBundle\Naming\SemanticConventionNamespaces;
use Symfony\Component\Config\Definition\Builder\ArrayNodeDefinition;
use Symfony\Component\Config\Definition\Builder\TreeBuilder;
use Symfony\Component\Config\Definition\ConfigurationInterface;

/**
 * @internal
 */
class Configuration implements ConfigurationInterface
{
    public const DEFAULT_APP_NAME = '%app_name%';

    public const DEFAULT_UNTRACED_COMMANDS = ['messenger:consume', 'cache:*', 'assets:*'];

    public function getConfigTreeBuilder(): TreeBuilder
    {
        $treeBuilder = new TreeBuilder('keboola_open_telemetry');

        /** @var ArrayNodeDefinition $rootNode */
        $rootNode = $treeBuilder->getRootNode();

        $rootNode
            ->children()
                ->scalarNode('app_name')
                    ->defaultValue(self::DEFAULT_APP_NAME)
                    ->cannotBeEmpty()
                    ->validate()
                        ->ifTrue(static fn(mixed $value): bool => !is_string($value))
                        ->thenInvalid('app_name must be a string, %s given')
                    ->end()
                    // rejected, not lowercased: the attribute keys hold the name exactly as it is written
                    ->validate()
                        ->ifTrue(static fn(string $appName): bool => !preg_match('/^[a-z][a-z0-9_.-]*$/D', $appName))
                        ->thenInvalid(
                            'app_name %s is not a valid name: use lowercase letters, digits, "_", "." and "-", '
                                . 'and start with a letter',
                        )
                    ->end()
                    ->validate()
                        ->ifTrue(static fn(string $appName): bool => in_array(
                            explode('.', $appName, 2)[0],
                            SemanticConventionNamespaces::all(),
                            true,
                        ))
                        ->thenInvalid('app_name %s starts with a semantic-convention namespace, choose another name')
                    ->end()
                ->end()
                ->arrayNode('messenger')
                    ->addDefaultsIfNotSet()
                    ->children()
                        ->booleanNode('enabled')->defaultTrue()->end()
                        ->booleanNode('propagation')->defaultTrue()->end()
                    ->end()
                ->end()
                ->arrayNode('console')
                    ->addDefaultsIfNotSet()
                    ->children()
                        ->arrayNode('untraced_commands')
                            ->performNoDeepMerging()
                            ->defaultValue(self::DEFAULT_UNTRACED_COMMANDS)
                            ->scalarPrototype()
                                ->cannotBeEmpty()
                                // fnmatch() throws on anything else, and a command must not fail on tracing
                                ->validate()
                                    ->ifTrue(static fn(mixed $value): bool => !is_string($value))
                                    ->thenInvalid('untraced_commands must hold strings, %s given')
                                ->end()
                            ->end()
                        ->end()
                    ->end()
                ->end()
                ->arrayNode('logs')
                    ->addDefaultsIfNotSet()
                    ->children()
                        ->booleanNode('processor')->defaultTrue()->end()
                        ->booleanNode('decorate_json_formatter')->defaultTrue()->end()
                    ->end()
                ->end()
                ->arrayNode('build_warnings')
                    ->addDefaultsIfNotSet()
                    ->children()
                        ->booleanNode('missing_protobuf')->defaultTrue()->end()
                    ->end()
                ->end()
            ->end();

        return $treeBuilder;
    }
}

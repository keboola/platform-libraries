<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\DependencyInjection\Compiler;

use Keboola\ApiBundle\DependencyInjection\KeboolaApiExtension;
use Keboola\PermissionChecker\PermissionChecker;
use LogicException;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Reference;

/**
 * Gives the client of the authorization check to every PermissionChecker of the container, also to one a service
 * registers itself, which replaces the definition of this bundle. A checker without the client decides by its
 * rules in every project and says nothing, so the build fails for a checker which cannot take it.
 */
final class AuthzCheckPass implements CompilerPassInterface
{
    private const CLIENT_ARGUMENT = 0;
    private const LOGGER_ARGUMENT = 1;

    public function process(ContainerBuilder $container): void
    {
        if (!$container->hasDefinition(KeboolaApiExtension::AUTHZ_CLIENT_ID)) {
            return;
        }

        $checkers = 0;
        foreach ($container->getDefinitions() as $id => $definition) {
            $class = $container->getParameterBag()->resolveValue($definition->getClass());
            if ($definition->isAbstract() || !is_string($class)) {
                continue;
            }
            $reflection = $container->getReflectionClass($class, false);
            if ($reflection === null
                || ($reflection->getName() !== PermissionChecker::class
                    && !$reflection->isSubclassOf(PermissionChecker::class))
            ) {
                continue;
            }

            // A subclass with its own constructor takes other arguments.
            $takesArguments = $reflection->getConstructor()?->getDeclaringClass()->getName()
                === PermissionChecker::class;
            $this->wire($container, $id, $definition, $takesArguments);
            $checkers++;
        }

        if ($checkers === 0) {
            throw $this->cannotWire('No service is a PermissionChecker.');
        }
    }

    private function wire(ContainerBuilder $container, string $id, Definition $definition, bool $takesArguments): void
    {
        $arguments = $definition->getArguments();
        if (!$takesArguments || $definition->isSynthetic() || $definition->getFactory() !== null
            || ($arguments[self::CLIENT_ARGUMENT] ?? null) !== null
        ) {
            throw $this->cannotWire(sprintf(
                'The service "%s" builds its PermissionChecker itself (own factory, constructor or client).',
                $id,
            ));
        }

        $arguments[self::CLIENT_ARGUMENT] = new Reference(KeboolaApiExtension::AUTHZ_CLIENT_ID);
        // A logger set by its name stays under the name of the parameter, a second one by position would break the
        // constructor.
        if (!array_key_exists('logger', $arguments)) {
            // Aliases are resolved by this stage of the build, so a new reference has to name the service itself.
            $logger = 'logger';
            while ($container->hasAlias($logger)) {
                $logger = (string) $container->getAlias($logger);
            }
            $arguments[self::LOGGER_ARGUMENT] ??= new Reference($logger);
        }
        // PHP takes positional arguments only before named ones.
        $positional = array_filter($arguments, is_int(...), ARRAY_FILTER_USE_KEY);
        ksort($positional);
        $definition->setArguments($positional + $arguments);
    }

    private function cannotWire(string $reason): LogicException
    {
        return new LogicException(sprintf(
            'keboola_api.authz_check_enabled is set, but the check would have no effect. %s Register %s without'
            . ' a factory and without arguments for its client.',
            $reason,
            PermissionChecker::class,
        ));
    }
}

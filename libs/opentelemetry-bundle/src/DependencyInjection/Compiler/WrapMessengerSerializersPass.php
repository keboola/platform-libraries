<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection\Compiler;

use Keboola\OpenTelemetryBundle\Messenger\TraceContextSerializer;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Reference;

/**
 * Wraps the serializer of every Messenger transport that FrameworkBundle defines (record 0019).
 *
 * @internal
 */
class WrapMessengerSerializersPass implements CompilerPassInterface
{
    public const ENABLED_PARAMETER = 'keboola_open_telemetry.messenger.propagation';

    // the arguments of TransportFactory::createTransport() are the DSN, the options and the serializer
    private const SERIALIZER_ARGUMENT = 2;

    public function process(ContainerBuilder $container): void
    {
        if ($container->getParameter(self::ENABLED_PARAMETER) !== true) {
            return;
        }

        foreach (array_keys($container->findTaggedServiceIds('messenger.receiver')) as $id) {
            $definition = $container->getDefinition($id);
            $factory = $definition->getFactory();
            if (!is_array($factory)
                || !$factory[0] instanceof Reference
                || (string) $factory[0] !== 'messenger.transport_factory'
            ) {
                continue;
            }

            $serializer = $definition->getArguments()[self::SERIALIZER_ARGUMENT] ?? null;
            if ($serializer instanceof Reference || $serializer instanceof Definition) {
                $definition->replaceArgument(
                    self::SERIALIZER_ARGUMENT,
                    new Definition(TraceContextSerializer::class, [$serializer]),
                );
            }
        }
    }
}

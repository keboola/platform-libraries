<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection\Compiler;

use Keboola\OpenTelemetryBundle\Log\TraceContextFormatter;
use Monolog\Formatter\JsonFormatter;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;

class DecorateJsonFormatterPass implements CompilerPassInterface
{
    public const ENABLED_PARAMETER = 'keboola_open_telemetry.logs.decorate_json_formatter';

    public function process(ContainerBuilder $container): void
    {
        if ($container->getParameter(self::ENABLED_PARAMETER) !== true) {
            return;
        }

        foreach ($container->getDefinitions() as $definition) {
            /** @var list<array{0: string, 1: array<mixed>, 2?: bool}> $calls */
            $calls = $definition->getMethodCalls();
            foreach ($calls as $index => [$method, $arguments]) {
                if ($method !== 'setFormatter' || !($arguments[0] ?? null) instanceof Reference) {
                    continue;
                }

                $decorator = $this->decorate($container, (string) $arguments[0]);
                if ($decorator !== null) {
                    $calls[$index][1] = [$decorator];
                }
            }
            $definition->setMethodCalls($calls);
        }
    }

    private function decorate(ContainerBuilder $container, string $id): ?Reference
    {
        if (!$container->hasDefinition($id) && !$container->hasAlias($id)) {
            return null;
        }

        $class = $container->getParameterBag()->resolveValue($container->findDefinition($id)->getClass());
        if (!is_string($class) || !is_a($class, JsonFormatter::class, true)) {
            return null;
        }

        $decoratorId = 'keboola_open_telemetry.trace_context_formatter.' . $id;
        if (!$container->hasDefinition($decoratorId)) {
            $container->register($decoratorId, TraceContextFormatter::class)
                ->setArguments([new Reference($id)])
                ->setPublic(false);
        }

        return new Reference($decoratorId);
    }
}

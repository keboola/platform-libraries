<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection\Compiler;

use Keboola\OpenTelemetryBundle\Log\TraceContextFormatterConfigurator;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;

/**
 * @internal
 */
class DecorateJsonFormatterPass implements CompilerPassInterface
{
    public const ENABLED_PARAMETER = 'keboola_open_telemetry.logs.decorate_json_formatter';

    public function process(ContainerBuilder $container): void
    {
        if ($container->getParameter(self::ENABLED_PARAMETER) !== true) {
            return;
        }

        foreach ($container->getDefinitions() as $definition) {
            if ($this->setsFormatter($definition) && !$this->hasOwnConfigurator($definition)) {
                $definition->setConfigurator([
                    new Definition(
                        TraceContextFormatterConfigurator::class,
                        $definition->getConfigurator() === null ? [] : [$definition->getConfigurator()],
                    ),
                    '__invoke',
                ]);
            }
        }
    }

    private function setsFormatter(Definition $definition): bool
    {
        /** @var list<array{0: string, 1: array<mixed>}> $calls */
        $calls = $definition->getMethodCalls();
        foreach ($calls as [$method]) {
            if ($method === 'setFormatter') {
                return true;
            }
        }

        return false;
    }

    private function hasOwnConfigurator(Definition $definition): bool
    {
        $configurator = $definition->getConfigurator();

        return is_array($configurator)
            && $configurator[0] instanceof Definition
            && $configurator[0]->getClass() === TraceContextFormatterConfigurator::class;
    }
}

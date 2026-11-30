<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection\Compiler;

use Keboola\OpenTelemetryBundle\Log\PlainTraceContextJsonFormatter;
use Keboola\OpenTelemetryBundle\Log\TraceContextJsonFormatter;
use Monolog\Formatter\JsonFormatter;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;

class SwapJsonFormatterPass implements CompilerPassInterface
{
    public const ENABLED_PARAMETER = 'keboola_open_telemetry.logs.swap_json_formatter';

    // every replacement keeps the constructor, the defaults and the output of the class it replaces
    private const REPLACEMENTS = [
        JsonFormatter::class => PlainTraceContextJsonFormatter::class,
        'Keboola\ErrorControl\Monolog\Formatter\JsonFormatter' => TraceContextJsonFormatter::class,
    ];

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

                $replacement = $this->replaceFormatter($container, (string) $arguments[0]);
                if ($replacement !== null) {
                    $calls[$index][1] = [$replacement];
                }
            }
            $definition->setMethodCalls($calls);
        }
    }

    private function replaceFormatter(ContainerBuilder $container, string $id): ?Reference
    {
        if (!$container->hasDefinition($id) && !$container->hasAlias($id)) {
            return null;
        }

        $formatter = $container->findDefinition($id);
        $class = $container->getParameterBag()->resolveValue($formatter->getClass());
        // a factory decides the class of its product, whatever the definition declares
        if ($formatter->getFactory() !== null || !is_string($class) || !isset(self::REPLACEMENTS[$class])) {
            return null;
        }

        $replacementId = 'keboola_open_telemetry.swapped_formatter.' . $id;
        if (!$container->hasDefinition($replacementId)) {
            $replacement = clone $formatter;
            $replacement->setClass(self::REPLACEMENTS[$class])->setPublic(false);
            $container->setDefinition($replacementId, $replacement);
        }

        return new Reference($replacementId);
    }
}

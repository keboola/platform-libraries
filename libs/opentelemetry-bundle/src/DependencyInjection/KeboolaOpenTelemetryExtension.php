<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection;

use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\SwapJsonFormatterPass;
use Keboola\OpenTelemetryBundle\Log\TraceContextJsonFormatter;
use Keboola\OpenTelemetryBundle\Log\TraceContextProcessor;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Extension\Extension;

class KeboolaOpenTelemetryExtension extends Extension
{
    public function load(array $configs, ContainerBuilder $container): void
    {
        /** @var array{logs: array{processor: bool, swap_json_formatter: bool}} $config */
        $config = $this->processConfiguration(new Configuration(), $configs);

        $this->registerLogs($config['logs'], $container);
    }

    /**
     * @param array{processor: bool, swap_json_formatter: bool} $config
     */
    private function registerLogs(array $config, ContainerBuilder $container): void
    {
        $container->register('keboola_open_telemetry.log_formatter', TraceContextJsonFormatter::class);
        $container->setParameter(SwapJsonFormatterPass::ENABLED_PARAMETER, $config['swap_json_formatter']);

        if ($config['processor']) {
            // without a "handler" attribute the processor runs on the loggers, before any handler buffers the record
            $container->register('keboola_open_telemetry.log_processor', TraceContextProcessor::class)
                ->addTag('monolog.processor');
        }
    }
}

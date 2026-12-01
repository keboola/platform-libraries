<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection;

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\SwapJsonFormatterPass;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\WrapMessengerSerializersPass;
use Keboola\OpenTelemetryBundle\Log\TraceContextJsonFormatter;
use Keboola\OpenTelemetryBundle\Log\TraceContextProcessor;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextListener;
use Keboola\OpenTelemetryBundle\Messenger\WorkerUnitListener;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\TracerInterface;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use OpenTelemetry\Context\Propagation\TextMapPropagatorInterface;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Extension\Extension;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;

class KeboolaOpenTelemetryExtension extends Extension
{
    public const APP_NAME_PARAMETER = 'keboola_open_telemetry.app_name';

    private const BUILD_TIME_SETTINGS = [
        'app_name',
        'console.enabled',
        'messenger.enabled',
        'messenger.propagation',
        'logs.processor',
        'logs.swap_json_formatter',
    ];

    public function load(array $configs, ContainerBuilder $container): void
    {
        // before the configuration is processed: its checks do not run on the placeholder of a variable
        $this->rejectEnvironmentVariables($configs, $container);

        /**
         * @var array{
         *     app_name: string,
         *     console: array{enabled: bool, untraced_commands: list<string>},
         *     messenger: array{enabled: bool, propagation: bool},
         *     logs: array{processor: bool, swap_json_formatter: bool},
         * } $config
         */
        $config = $this->processConfiguration(new Configuration(), $configs);

        $this->registerServices($config['app_name'], $container);
        $this->registerConsole($config['console'], $container);
        $this->registerMessenger($config['messenger'], $container);
        $this->registerLogs($config['logs'], $container);
    }

    /**
     * @param array{enabled: bool, untraced_commands: list<string>} $config
     */
    private function registerConsole(array $config, ContainerBuilder $container): void
    {
        // symfony/console is optional
        if ($config['enabled'] && class_exists(ConsoleEvents::class)) {
            $container->register('keboola_open_telemetry.console_tracer', ConsoleTracer::class)
                ->setArguments([$this->globalTracerProvider(), $config['untraced_commands']])
                ->addTag('kernel.event_subscriber');
        }
    }

    /**
     * @param array{enabled: bool, propagation: bool} $config
     */
    private function registerMessenger(array $config, ContainerBuilder $container): void
    {
        $container->setParameter(WrapMessengerSerializersPass::ENABLED_PARAMETER, $config['propagation']);

        // symfony/messenger is optional
        if (!class_exists(WorkerRunningEvent::class)) {
            return;
        }
        if ($config['enabled']) {
            $container->register('keboola_open_telemetry.messenger_unit_listener', WorkerUnitListener::class)
                ->addTag('kernel.event_subscriber');
        }
        if ($config['propagation']) {
            $container->register('keboola_open_telemetry.messenger_trace_listener', TraceContextListener::class)
                ->addTag('kernel.event_subscriber');
        }
    }

    /**
     * @param array<mixed> $configs
     */
    private function rejectEnvironmentVariables(array $configs, ContainerBuilder $container): void
    {
        foreach ($configs as $config) {
            foreach (self::BUILD_TIME_SETTINGS as $setting) {
                $value = $config;
                foreach (explode('.', $setting) as $key) {
                    $value = is_array($value) ? $value[$key] ?? null : null;
                }

                $usedEnvironmentVariables = [];
                $container->resolveEnvPlaceholders($value, null, $usedEnvironmentVariables);
                if ($usedEnvironmentVariables !== []) {
                    throw new InvalidConfigurationException(sprintf(
                        'keboola_open_telemetry.%s is read when the container is built, '
                            . 'an environment variable cannot set it',
                        $setting,
                    ));
                }
            }
        }
    }

    private function registerServices(string $appName, ContainerBuilder $container): void
    {
        $container->setParameter(self::APP_NAME_PARAMETER, $appName);

        $container->register(TracerProviderInterface::class, TracerProviderInterface::class)
            ->setFactory([Globals::class, 'tracerProvider']);
        $container->register(TextMapPropagatorInterface::class, TextMapPropagatorInterface::class)
            ->setFactory([Globals::class, 'propagator']);
        $container->register('keboola_open_telemetry.tracer', TracerInterface::class)
            ->setFactory([$this->globalTracerProvider(), 'getTracer'])
            ->setArguments([$appName]);
    }

    // not the service of the interface: the application may define its own
    private function globalTracerProvider(): Definition
    {
        return (new Definition(TracerProviderInterface::class))->setFactory([Globals::class, 'tracerProvider']);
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

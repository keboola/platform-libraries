<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection;

use Keboola\OpenTelemetryBundle\Console\ConsoleTracer;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\DecorateJsonFormatterPass;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\WrapMessengerSerializersPass;
use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Keboola\OpenTelemetryBundle\Log\TraceContextProcessor;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextListener;
use Keboola\OpenTelemetryBundle\Messenger\WorkerContextListener;
use Keboola\OpenTelemetryBundle\Messenger\WorkerUnitListener;
use Keboola\OpenTelemetryBundle\Tracing\RoutePathListener;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\TracerInterface;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use OpenTelemetry\Context\Propagation\TextMapPropagatorInterface;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\Config\Definition\Processor;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\DependencyInjection\Argument\ServiceClosureArgument;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\ContainerInterface;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Exception\EnvNotFoundException;
use Symfony\Component\DependencyInjection\Extension\Extension;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;

/**
 * @internal
 */
class KeboolaOpenTelemetryExtension extends Extension
{
    public const APP_NAME_PARAMETER = 'keboola_open_telemetry.app_name';
    public const MISSING_PROTOBUF_WARNING_PARAMETER = 'keboola_open_telemetry.build_warnings.missing_protobuf';

    private const BUILD_TIME_SETTINGS = [
        'app_name',
        'messenger.enabled',
        'messenger.propagation',
        'console.untraced_commands',
        'logs.processor',
        'logs.decorate_json_formatter',
        'build_warnings.missing_protobuf',
    ];

    public function load(array $configs, ContainerBuilder $container): void
    {
        // before the configuration is processed: its checks do not run on the placeholder of a variable
        $this->rejectEnvironmentVariables($configs, $container);

        // the checks of the configuration do not run on a default value
        $appName = (new Processor())->processConfiguration(new Configuration(), $configs)['app_name'];
        if ($appName === Configuration::DEFAULT_APP_NAME) {
            $configs[] = ['app_name' => $this->readAppNameParameter($container)];
        }

        /**
         * @var array{
         *     app_name: string,
         *     messenger: array{enabled: bool, propagation: bool},
         *     console: array{untraced_commands: list<string>},
         *     logs: array{processor: bool, decorate_json_formatter: bool},
         *     build_warnings: array{missing_protobuf: bool},
         * } $config
         */
        $config = $this->processConfiguration(new Configuration(), $configs);

        $this->registerServices($config['app_name'], $container);
        $this->registerRoutePaths($container);
        $this->registerConsole($config['console'], $container);
        $this->registerMessenger($config['messenger'], $container);
        $this->registerLogs($config['logs'], $container);
        $container->setParameter(
            self::MISSING_PROTOBUF_WARNING_PARAMETER,
            $config['build_warnings']['missing_protobuf'],
        );
    }

    private function registerRoutePaths(ContainerBuilder $container): void
    {
        $container->register('keboola_open_telemetry.route_path_listener', RoutePathListener::class)
            ->setArguments([
                new ServiceClosureArgument(new Reference('router', ContainerInterface::NULL_ON_INVALID_REFERENCE)),
                '%kernel.build_dir%',
                '%kernel.debug%',
            ])
            ->addTag('kernel.event_subscriber')
            ->addTag('kernel.cache_warmer');
    }

    /**
     * @param array{untraced_commands: list<string>} $config
     */
    private function registerConsole(array $config, ContainerBuilder $container): void
    {
        // symfony/console is optional
        if (class_exists(ConsoleEvents::class)) {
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
        // whatever the settings: no worker may put its messages into one trace
        $container->register('keboola_open_telemetry.messenger_context_listener', WorkerContextListener::class)
            ->addTag('kernel.event_subscriber');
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

    private function readAppNameParameter(ContainerBuilder $container): mixed
    {
        if (!$container->hasParameter('app_name')) {
            throw new InvalidConfigurationException(
                'keboola_open_telemetry.app_name has no value: define the container parameter "app_name", '
                    . 'or set "app_name" in the "keboola_open_telemetry" config',
            );
        }

        try {
            return $container->resolveEnvPlaceholders(Configuration::DEFAULT_APP_NAME, true);
        } catch (EnvNotFoundException $e) {
            throw new InvalidConfigurationException(
                'keboola_open_telemetry.app_name is read when the container is built, and the environment variable '
                    . 'behind the parameter "app_name" is not set: set it for the build, or set "app_name" in the '
                    . '"keboola_open_telemetry" config. ' . $e->getMessage(),
                previous: $e,
            );
        }
    }

    private function registerServices(string $appName, ContainerBuilder $container): void
    {
        $container->setParameter(self::APP_NAME_PARAMETER, $appName);

        $container->register(TracerProviderInterface::class, TracerProviderInterface::class)
            ->setFactory([Globals::class, 'tracerProvider']);
        $container->register(TextMapPropagatorInterface::class, TextMapPropagatorInterface::class)
            ->setFactory([Globals::class, 'propagator']);
        $container->register(KeboolaOpenTelemetryBundle::TRACER_SERVICE_ID, TracerInterface::class)
            ->setFactory([$this->globalTracerProvider(), 'getTracer'])
            ->setArguments([$appName]);
        // by type only: a service has one app tracer, and an alias of the application for the type wins
        $container->setAlias(TracerInterface::class, KeboolaOpenTelemetryBundle::TRACER_SERVICE_ID);
    }

    // not the service of the interface: the application may define its own
    private function globalTracerProvider(): Definition
    {
        return (new Definition(TracerProviderInterface::class))->setFactory([Globals::class, 'tracerProvider']);
    }

    /**
     * @param array{processor: bool, decorate_json_formatter: bool} $config
     */
    private function registerLogs(array $config, ContainerBuilder $container): void
    {
        $container->setParameter(DecorateJsonFormatterPass::ENABLED_PARAMETER, $config['decorate_json_formatter']);

        if ($config['processor']) {
            // without a "handler" attribute the processor runs on the loggers, before any handler buffers the record
            $container->register('keboola_open_telemetry.log_processor', TraceContextProcessor::class)
                ->addTag('monolog.processor');
        }
    }
}

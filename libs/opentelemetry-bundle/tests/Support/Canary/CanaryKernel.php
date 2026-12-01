<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\SqliteTransportFactory;
use Symfony\Bundle\FrameworkBundle\FrameworkBundle;
use Symfony\Bundle\MonologBundle\MonologBundle;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\HttpKernel\Kernel;
use Symfony\Component\HttpKernel\KernelEvents;

/**
 * An application with FrameworkBundle, MonologBundle and the package, which runs the canary scenario for a
 * request, a console command and a message. It logs JSON, as the services do.
 */
class CanaryKernel extends Kernel
{
    public function __construct(private readonly string $directory)
    {
        parent::__construct('canary', false);
    }

    public function boot(): void
    {
        Scenario::register();
        parent::boot();
    }

    public function registerBundles(): iterable
    {
        yield new FrameworkBundle();
        yield new MonologBundle();
        yield new KeboolaOpenTelemetryBundle();
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        $loader->load(function (ContainerBuilder $container): void {
            $transport = [
                'dsn' => 'sqlite-test://' . $this->directory . '/queue.sqlite',
                'serializer' => CanaryHeaderSerializer::class,
                'retry_strategy' => ['max_retries' => 0],
            ];
            $container->loadFromExtension('framework', [
                'secret' => 'test',
                'http_method_override' => false,
                'handle_all_throwables' => true,
                'php_errors' => ['log' => true],
                'messenger' => [
                    'failure_transport' => 'failed',
                    'transports' => ['async' => $transport, 'failed' => $transport],
                    'routing' => [CanaryMessage::class => 'async'],
                ],
            ]);
            $container->loadFromExtension('monolog', [
                'handlers' => ['main' => [
                    'type' => 'stream',
                    'path' => 'php://stderr',
                    'level' => 'info',
                    'channels' => ['!event'],
                    'formatter' => 'monolog.formatter.json',
                ]],
            ]);
            $container->loadFromExtension('keboola_open_telemetry', ['app_name' => 'my-app']);

            $container->register(Scenario::class, Scenario::class)->setArguments([new Reference('logger')]);
            $container->setAlias('canary.bus', 'messenger.default_bus')->setPublic(true);
            $container->register(CanaryHeaderSerializer::class, CanaryHeaderSerializer::class);
            $container->register(SqliteTransportFactory::class, SqliteTransportFactory::class)
                ->addTag('messenger.transport_factory');
            $container->register(CanaryHandler::class, CanaryHandler::class)
                ->setArguments([new Reference(Scenario::class)])
                ->addTag('messenger.message_handler');
            $container->register(CanaryCommand::class, CanaryCommand::class)
                ->setArguments([new Reference(Scenario::class)])
                ->addTag('console.command');
            $container->register(CanaryRequestListener::class, CanaryRequestListener::class)
                ->setArguments([new Reference(Scenario::class)])
                ->addTag('kernel.event_listener', ['event' => KernelEvents::REQUEST]);
        });
    }

    public function getProjectDir(): string
    {
        return $this->directory;
    }

    public function getCacheDir(): string
    {
        return $this->directory . '/cache';
    }

    public function getLogDir(): string
    {
        return $this->directory . '/log';
    }
}

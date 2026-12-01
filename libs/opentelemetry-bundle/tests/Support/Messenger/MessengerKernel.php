<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Psr\Log\NullLogger;
use Symfony\Bundle\FrameworkBundle\FrameworkBundle;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\HttpKernel\Kernel;

/**
 * An application with Messenger, as FrameworkBundle sets it up. The service sets nothing for the package but its
 * name.
 */
class MessengerKernel extends Kernel
{
    /**
     * @param array<string, bool> $messenger the settings of the package
     */
    public function __construct(
        private readonly string $directory,
        private readonly string $dsn,
        private readonly string $serializer,
        private readonly array $messenger,
    ) {
        parent::__construct('test', true);
    }

    public function registerBundles(): iterable
    {
        yield new FrameworkBundle();
        yield new KeboolaOpenTelemetryBundle();
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        $loader->load(function (ContainerBuilder $container): void {
            $transport = fn(string $name, int $retries): array => [
                // each in-memory transport is a queue of its own, a SQLite file holds one queue per name
                'dsn' => $this->dsn,
                'retry_strategy' => ['max_retries' => $retries, 'delay' => 0, 'jitter' => 0],
            ] + ($this->serializer === 'php' ? [] : [
                'serializer' => $this->serializer === 'json'
                    ? 'messenger.transport.symfony_serializer'
                    : StampDroppingSerializer::class,
            ]);

            $container->loadFromExtension('framework', [
                'secret' => 'test',
                'test' => true,
                'http_method_override' => false,
                'handle_all_throwables' => true,
                'php_errors' => ['log' => true],
                'serializer' => ['enabled' => true],
                'messenger' => [
                    'failure_transport' => 'failed',
                    'transports' => ['async' => $transport('async', 1), 'failed' => $transport('failed', 0)],
                    'routing' => [Ping::class => 'async', Batched::class => 'async'],
                ],
            ]);
            $container->loadFromExtension('keboola_open_telemetry', [
                'app_name' => 'my-app',
                'messenger' => $this->messenger,
            ]);

            // the standard error stream stays empty unless PHP or the SDK write to it
            $container->register('logger', NullLogger::class);
            $container->register(Probe::class, Probe::class)->setPublic(true)->addTag('kernel.event_subscriber');
            foreach ([PingHandler::class, BatchedHandler::class] as $handler) {
                $container->register($handler, $handler)
                    ->setArguments([new Reference(Probe::class)])
                    ->addTag('messenger.message_handler');
            }
            $container->register(StampDroppingSerializer::class, StampDroppingSerializer::class);
            foreach ([SqliteTransportFactory::class, BodyOnlyTransportFactory::class] as $factory) {
                $container->register($factory, $factory)->addTag('messenger.transport_factory');
            }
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

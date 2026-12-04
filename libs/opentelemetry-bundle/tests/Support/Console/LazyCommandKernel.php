<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\AsCommandOnMethods\MarkedMethodCommandsService;
use Keboola\OpenTelemetryBundle\Tests\Support\Console\AsCommandOnMethods\MethodCommandsService;
use Psr\Log\NullLogger;
use Symfony\Bundle\FrameworkBundle\FrameworkBundle;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\HttpKernel\Kernel;

/**
 * An application with FrameworkBundle, which registers the commands with `#[AsCommand]` as lazy ones.
 */
class LazyCommandKernel extends Kernel
{
    public function __construct(private readonly string $directory)
    {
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
            $container->loadFromExtension('framework', [
                'secret' => 'test',
                'test' => true,
                'http_method_override' => false,
                'handle_all_throwables' => true,
                'php_errors' => ['log' => true],
            ] + (Kernel::VERSION_ID >= 70300 ? ['property_info' => ['with_constructor_extractor' => true]] : []));
            $container->loadFromExtension('keboola_open_telemetry', ['app_name' => 'my-app']);
            $container->register('logger', NullLogger::class);
            $commands = [LazyMarkedCommand::class, LazyPlainCommand::class];
            if (MethodCommandSupport::isAvailable()) {
                $commands[] = MethodCommandsService::class;
                $commands[] = MarkedMethodCommandsService::class;
            }
            foreach ($commands as $command) {
                $container->register($command, $command)->setAutoconfigured(true);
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

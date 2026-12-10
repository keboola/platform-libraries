<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Service;

use Symfony\Bundle\FrameworkBundle\FrameworkBundle;
use Symfony\Bundle\FrameworkBundle\Kernel\MicroKernelTrait;
use Symfony\Component\DependencyInjection\Loader\Configurator\ContainerConfigurator;
use Symfony\Component\HttpKernel\Kernel;
use Symfony\Component\Routing\Loader\Configurator\RoutingConfigurator;

/**
 * The application kernel of a service: it extends Kernel, which gets HttpKernelInterface through KernelInterface.
 * TEST_KERNEL_DIRECTORY is a writable directory for its cache and logs.
 */
class FrameworkKernel extends Kernel
{
    use MicroKernelTrait;

    public function registerBundles(): iterable
    {
        yield new FrameworkBundle();
    }

    public function getProjectDir(): string
    {
        return (string) getenv('TEST_KERNEL_DIRECTORY');
    }

    protected function configureContainer(ContainerConfigurator $container): void
    {
        $container->extension('framework', ['secret' => 'secret', 'http_method_override' => false]);
    }

    protected function configureRoutes(RoutingConfigurator $routes): void
    {
    }
}

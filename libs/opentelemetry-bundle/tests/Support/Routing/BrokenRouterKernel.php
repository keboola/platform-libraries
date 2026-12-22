<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Routing;

use Symfony\Component\DependencyInjection\Loader\Configurator\ContainerConfigurator;

/**
 * An application whose router cannot be built: the variable of its default URI is not set.
 */
class BrokenRouterKernel extends RoutingTestKernel
{
    protected function configureContainer(ContainerConfigurator $container): void
    {
        parent::configureContainer($container);
        $container->extension('framework', ['router' => ['default_uri' => '%env(TEST_UNSET_URI)%']]);
    }
}

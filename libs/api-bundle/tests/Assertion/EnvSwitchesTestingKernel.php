<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;

/**
 * The testing kernel with the pod switches set by env placeholders, which the container build does not read.
 */
class EnvSwitchesTestingKernel extends AssertionTestingKernel
{
    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        parent::registerContainerConfiguration($loader);
        $loader->load(function (ContainerBuilder $container): void {
            $container->loadFromExtension('keboola_api', [
                'assertion_pods_enabled' => '%env(bool:TEST_ASSERTION_PODS)%',
                'assertion_refuse_pods' => '%env(bool:TEST_ASSERTION_REFUSE_PODS)%',
            ]);
        });
    }
}

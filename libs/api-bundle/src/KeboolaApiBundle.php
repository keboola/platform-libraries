<?php

declare(strict_types=1);

namespace Keboola\ApiBundle;

use Keboola\ApiBundle\DependencyInjection\Compiler\AuthzCheckPass;
use Keboola\ApiBundle\DependencyInjection\KeboolaApiExtension;
use Symfony\Component\DependencyInjection\Compiler\PassConfig;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Extension\ExtensionInterface;
use Symfony\Component\HttpKernel\Bundle\AbstractBundle;

class KeboolaApiBundle extends AbstractBundle
{
    public function getContainerExtension(): ?ExtensionInterface
    {
        return new KeboolaApiExtension();
    }

    public function build(ContainerBuilder $container): void
    {
        parent::build($container);
        // After autowiring and child definitions, so that every checker shows how it is built.
        $container->addCompilerPass(new AuthzCheckPass(), PassConfig::TYPE_BEFORE_REMOVING);
    }
}

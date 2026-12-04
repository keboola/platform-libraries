<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Keboola\OpenTelemetryBundle\Tests\Unit\TestKernel;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;

class ServicesTestKernel extends TestKernel
{
    /**
     * @param array<string, mixed> $bundleConfig
     */
    public function __construct(
        array $bundleConfig,
        string $workDir,
        private readonly bool $ownTracerProvider = false,
    ) {
        parent::__construct($bundleConfig, $workDir);
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        parent::registerContainerConfiguration($loader);

        $loader->load(function (ContainerBuilder $container): void {
            if ($this->ownTracerProvider) {
                $container->register(TracerProviderInterface::class, OwnTracerProvider::class);
            }
            $container->register(ServiceConsumer::class, ServiceConsumer::class)
                ->setAutowired(true)
                ->setArgument('$tracer', new Reference(KeboolaOpenTelemetryBundle::TRACER_SERVICE_ID))
                ->setPublic(true);
        });
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Keboola\OpenTelemetryBundle\Tests\Unit\TestKernel;
use OpenTelemetry\API\Trace\NoopTracer;
use OpenTelemetry\API\Trace\TracerInterface;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;

/**
 * An application whose service has only `TracerInterface` as a type, and that may define its own tracer.
 */
class TracerKernel extends TestKernel
{
    public const OWN_DEFINITION = 'definition';
    public const OWN_ALIAS = 'alias';

    /**
     * @param self::OWN_*|null $ownTracer how the application defines `TracerInterface` itself
     */
    public function __construct(string $workDir, private readonly ?string $ownTracer = null)
    {
        parent::__construct(['app_name' => 'my-app'], $workDir);
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        parent::registerContainerConfiguration($loader);

        $loader->load(function (ContainerBuilder $container): void {
            if ($this->ownTracer === self::OWN_DEFINITION) {
                $container->register(TracerInterface::class, NoopTracer::class)
                    ->setFactory([NoopTracer::class, 'getInstance']);
            }
            if ($this->ownTracer === self::OWN_ALIAS) {
                $container->register('app.tracer', NoopTracer::class)
                    ->setFactory([NoopTracer::class, 'getInstance']);
                $container->setAlias(TracerInterface::class, 'app.tracer');
            }
            $container->register(ServiceConsumer::class, ServiceConsumer::class)
                ->setAutowired(true)
                ->setArgument('$tracer', new Reference(KeboolaOpenTelemetryBundle::TRACER_SERVICE_ID))
                ->setPublic(true);
            $container->register(TracerConsumer::class, TracerConsumer::class)
                ->setAutowired(true)
                ->setPublic(true);
        });
    }
}

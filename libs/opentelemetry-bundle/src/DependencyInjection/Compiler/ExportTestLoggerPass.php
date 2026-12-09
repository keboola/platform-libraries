<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection\Compiler;

use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;

/**
 * The logger that TelemetryExportTestCase writes to, public in the `test` environment only (record 0048).
 *
 * @internal
 */
class ExportTestLoggerPass implements CompilerPassInterface
{
    public const SERVICE_ID = 'keboola_open_telemetry.export_test_logger';

    public function process(ContainerBuilder $container): void
    {
        if ($container->hasParameter('kernel.environment')
            && $container->getParameter('kernel.environment') === 'test'
            && $container->has('logger')
        ) {
            $container->setAlias(self::SERVICE_ID, 'logger')->setPublic(true);
        }
    }
}

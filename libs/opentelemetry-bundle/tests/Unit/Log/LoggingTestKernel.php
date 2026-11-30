<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Keboola\OpenTelemetryBundle\Tests\Unit\TestKernel;
use Symfony\Bundle\MonologBundle\MonologBundle;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;

class LoggingTestKernel extends TestKernel implements CompilerPassInterface
{
    public const BUFFERING_HANDLERS = ['fingers_crossed', 'buffer'];

    public function registerBundles(): iterable
    {
        yield from parent::registerBundles();
        yield new MonologBundle();
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        parent::registerContainerConfiguration($loader);

        $loader->load(function (ContainerBuilder $container): void {
            $handlers = [];
            foreach (self::BUFFERING_HANDLERS as $type) {
                $handlers[$type] = ['type' => $type, 'handler' => $type . '_output'];
                $handlers[$type . '_output'] = [
                    'type' => 'stream',
                    'path' => $this->getOutputPath($type),
                    'formatter' => 'keboola_open_telemetry.log_formatter',
                ];
            }

            $container->loadFromExtension('monolog', ['channels' => ['audit'], 'handlers' => $handlers]);
        });
    }

    // the compiled container holds the output paths, and PHP cannot redeclare its class for another work directory
    protected function getContainerClass(): string
    {
        return parent::getContainerClass() . md5($this->getProjectDir());
    }

    public function getOutputPath(string $handlerType): string
    {
        return $this->getLogDir() . '/' . $handlerType . '.log';
    }

    public function process(ContainerBuilder $container): void
    {
        $container->getDefinition('monolog.logger')->setPublic(true);
        $container->getDefinition('monolog.logger.audit')->setPublic(true);
    }
}

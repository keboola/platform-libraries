<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Closure;
use Keboola\OpenTelemetryBundle\Tests\Unit\TestKernel;
use Symfony\Bundle\MonologBundle\MonologBundle;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;

class FormatterTestKernel extends TestKernel implements CompilerPassInterface
{
    /**
     * @param array<string, mixed> $bundleConfig
     * @param Closure(ContainerBuilder): ?string $registerFormatter returns the "formatter" of the stream handler
     * @param array<string, mixed> $handlerOptions more options of the stream handler
     */
    public function __construct(
        array $bundleConfig,
        string $workDir,
        private readonly Closure $registerFormatter,
        private readonly array $handlerOptions = [],
    ) {
        parent::__construct($bundleConfig, $workDir);
    }

    public function registerBundles(): iterable
    {
        yield from parent::registerBundles();
        yield new MonologBundle();
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        parent::registerContainerConfiguration($loader);

        $loader->load(function (ContainerBuilder $container): void {
            $handler = ['type' => 'stream', 'path' => $this->getOutputPath()] + $this->handlerOptions;
            $formatterId = ($this->registerFormatter)($container);
            if ($formatterId !== null) {
                $handler['formatter'] = $formatterId;
            }

            $container->loadFromExtension('monolog', ['handlers' => ['main' => $handler]]);
        });
    }

    // the compiled container differs between tests, and PHP cannot redeclare its class
    protected function getContainerClass(): string
    {
        return parent::getContainerClass() . md5($this->getProjectDir());
    }

    public function getOutputPath(): string
    {
        return $this->getLogDir() . '/main.log';
    }

    public function process(ContainerBuilder $container): void
    {
        $container->getDefinition('monolog.logger')->setPublic(true);
        $container->getDefinition('monolog.handler.main')->setPublic(true);
        $container->getDefinition('monolog.formatter.json')->setPublic(true);
    }
}

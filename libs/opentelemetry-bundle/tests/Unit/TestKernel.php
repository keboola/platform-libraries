<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit;

use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\HttpKernel\Kernel;

class TestKernel extends Kernel
{
    /**
     * @param array<string, mixed> $bundleConfig
     * @param array<string, string|int|null> $parameters
     */
    public function __construct(
        private readonly array $bundleConfig,
        private readonly string $workDir,
        private readonly array $parameters = [],
    ) {
        parent::__construct('test', true);
    }

    public function registerBundles(): iterable
    {
        yield new KeboolaOpenTelemetryBundle();
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        $loader->load(function (ContainerBuilder $container): void {
            foreach ($this->parameters as $name => $value) {
                $container->setParameter($name, $value);
            }
            // an empty config stands for an application that has no config of the bundle
            if ($this->bundleConfig !== []) {
                $container->loadFromExtension('keboola_open_telemetry', $this->bundleConfig);
            }
        });
    }

    // the compiled container depends on the work directory, and PHP cannot redeclare its class for another one
    protected function getContainerClass(): string
    {
        return parent::getContainerClass() . md5($this->workDir);
    }

    public function getProjectDir(): string
    {
        return $this->workDir;
    }

    public function getCacheDir(): string
    {
        return $this->workDir . '/cache';
    }

    public function getLogDir(): string
    {
        return $this->workDir . '/log';
    }
}

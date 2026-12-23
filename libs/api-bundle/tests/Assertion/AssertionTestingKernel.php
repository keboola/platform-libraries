<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Keboola\ApiBundle\DependencyInjection\KeboolaApiExtension;
use Keboola\ApiBundle\StorageApiClient\StorageClientRequestFactory;
use Keboola\ApiBundle\Tests\KeboolaApiBundleTestingKernel;
use Keboola\ServiceClient\ServiceClient;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\Compiler\PassConfig;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;

/**
 * The testing kernel with Connection replaced by {@see FakeConnection}.
 */
class AssertionTestingKernel extends KeboolaApiBundleTestingKernel
{
    public const AUTHENTICATOR_ID = 'keboola.api_bundle.security.attribute_authenticator';

    public function __construct(
        private readonly string $connectionUrl,
        private readonly string $tokenPath,
        private readonly bool $assertionEnabled,
        private readonly string $cacheDir,
        private readonly bool $assertionPodsEnabled = false,
        private readonly bool $assertionRefusePods = false,
    ) {
        parent::__construct('test', false);
    }

    public function getCacheDir(): string
    {
        return $this->cacheDir;
    }

    protected function build(ContainerBuilder $container): void
    {
        parent::build($container);

        $container->addCompilerPass(
            new class($this->connectionUrl, $this->tokenPath) implements CompilerPassInterface {
                public function __construct(
                    private readonly string $connectionUrl,
                    private readonly string $tokenPath,
                ) {
                }

                public function process(ContainerBuilder $container): void
                {
                    $container->setDefinition(
                        ServiceClient::class,
                        new Definition(FakeServiceClient::class, [$this->connectionUrl]),
                    );
                    $container->getDefinition(KeboolaApiExtension::SERVICE_IDENTITY_ID)
                        ->setArguments([$this->tokenPath]);
                    $container->getDefinition(KeboolaApiExtension::CLOCK_ID)
                        ->setArguments([[TestClock::class, 'now']]);
                    $container->getDefinition(AssertionTestingKernel::AUTHENTICATOR_ID)->setPublic(true);
                    $container->getDefinition(StorageClientRequestFactory::class)->setPublic(true);
                }
            },
            PassConfig::TYPE_BEFORE_OPTIMIZATION,
        );
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        parent::registerContainerConfiguration($loader);
        $loader->load(function (ContainerBuilder $container): void {
            $container->loadFromExtension('keboola_api', [
                'assertion_enabled' => $this->assertionEnabled,
                'assertion_pods_enabled' => $this->assertionPodsEnabled,
                'assertion_refuse_pods' => $this->assertionRefusePods,
                'assertion_purpose' => 'vault',
                'auth' => ['client_options' => ['backoff_max_tries' => 0]],
            ]);
        });
    }
}

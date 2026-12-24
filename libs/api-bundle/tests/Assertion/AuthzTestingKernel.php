<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Closure;
use Keboola\ApiBundle\DependencyInjection\KeboolaApiExtension;
use Keboola\PermissionChecker\PermissionChecker;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\Compiler\PassConfig;
use Symfony\Component\DependencyInjection\ContainerBuilder;

/**
 * {@see AssertionTestingKernel} with the authorization check switch, bearer pass-on, a token exchange which
 * reaches the fake Connection, and a public PermissionChecker.
 */
class AuthzTestingKernel extends AssertionTestingKernel
{
    public function __construct(
        string $connectionUrl,
        private readonly string $serviceTokenPath,
        bool $assertionEnabled,
        string $cacheDir,
        private readonly bool|int|string|null $authzCheckEnabled,
        private readonly ?Closure $ownServices = null,
    ) {
        parent::__construct($connectionUrl, $serviceTokenPath, $assertionEnabled, $cacheDir);
    }

    protected function build(ContainerBuilder $container): void
    {
        parent::build($container);

        $container->addCompilerPass(
            new class($this->serviceTokenPath) implements CompilerPassInterface {
                public function __construct(private readonly string $serviceTokenPath)
                {
                }

                public function process(ContainerBuilder $container): void
                {
                    $container->getDefinition(KeboolaApiExtension::STORAGE_TOKEN_RESOLVER_CLIENT_ID)
                        ->setArguments([$this->serviceTokenPath]);
                    $container->findDefinition(PermissionChecker::class)->setPublic(true);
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
                'authz_check_enabled' => $this->authzCheckEnabled,
                'pass_on_bearer_enabled' => true,
            ]);
            // What the services.yaml of an application would add.
            if ($this->ownServices !== null) {
                ($this->ownServices)($container);
            }
        });
    }
}

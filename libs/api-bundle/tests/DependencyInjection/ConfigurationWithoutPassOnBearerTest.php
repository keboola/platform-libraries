<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\DependencyInjection;

use ArrayObject;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenAuthenticator;
use Keboola\ApiBundle\Tests\KeboolaApiBundleTestingKernel;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\Filesystem\Filesystem;
use Symfony\Component\Security\Core\Authentication\Token\Storage\TokenStorage;
use Symfony\Component\Security\Core\Authentication\Token\Storage\TokenStorageInterface;

class ConfigurationWithoutPassOnBearerTest extends TestCase
{
    public function testContainerBootsWithoutPassOnBearerEnabled(): void
    {
        $cacheDir = sys_get_temp_dir() . '/api-bundle-no-pass-on-' . bin2hex(random_bytes(6));
        $kernel = new class($cacheDir) extends KeboolaApiBundleTestingKernel {
            public function __construct(private readonly string $directory)
            {
                parent::__construct('test', false);
            }

            public function getCacheDir(): string
            {
                return $this->directory;
            }

            public function getLogDir(): string
            {
                return $this->directory;
            }

            public function registerContainerConfiguration(LoaderInterface $loader): void
            {
                $loader->load(static function (ContainerBuilder $container): void {
                    $container->setParameter('app_name', 'api-bundle-test');
                    $container->loadFromExtension('framework', [
                        'test' => true,
                        'secret' => 'test',
                        'http_method_override' => false,
                    ]);
                    $container->register(TokenStorageInterface::class, TokenStorage::class);
                    $container->register('test.authenticator_holder', ArrayObject::class)
                        ->setPublic(true)
                        ->setArguments([[new Reference(StorageApiTokenAuthenticator::class)]]);
                });
            }
        };

        try {
            $kernel->boot();
            $holder = $kernel->getContainer()->get('test.authenticator_holder');

            self::assertInstanceOf(ArrayObject::class, $holder);
            self::assertInstanceOf(StorageApiTokenAuthenticator::class, $holder[0]);
        } finally {
            $kernel->shutdown();
            (new Filesystem())->remove($cacheDir);
        }
    }
}

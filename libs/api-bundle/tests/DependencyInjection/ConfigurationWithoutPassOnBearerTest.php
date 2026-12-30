<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\DependencyInjection;

use ArrayObject;
use Keboola\ApiBundle\Attribute\StorageApiTokenAuth;
use Keboola\ApiBundle\Security\StorageApiToken\RequestToken;
use Keboola\ApiBundle\Security\StorageApiToken\RequestTokenType;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenAuthenticator;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenFactory;
use Keboola\ApiBundle\Tests\KeboolaApiBundleTestingKernel;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\ContainerInterface;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\Filesystem\Filesystem;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpKernel\KernelInterface;
use Symfony\Component\Security\Core\Authentication\Token\Storage\TokenStorage;
use Symfony\Component\Security\Core\Authentication\Token\Storage\TokenStorageInterface;

class ConfigurationWithoutPassOnBearerTest extends TestCase
{
    public function testMarkedRouteExchangesTheTokenWithoutPassOnBearerEnabled(): void
    {
        $cacheDir = sys_get_temp_dir() . '/api-bundle-no-pass-on-' . bin2hex(random_bytes(6));
        $kernel = $this->createKernelWithoutPassOnBearerEnabled($cacheDir);
        $request = new Request();
        $token = $this->createStub(StorageApiToken::class);
        $tokenFactory = $this->createMock(StorageApiTokenFactory::class);
        $tokenFactory->expects(self::once())
            ->method('exchangeFromProgrammaticToken')
            ->with($request, 'kbc_at_token')
            ->willReturn($token);
        $tokenFactory->expects(self::never())->method('verifyPassOnBearer');

        try {
            $kernel->boot();
            $container = $kernel->getContainer()->get('test.service_container');
            self::assertInstanceOf(ContainerInterface::class, $container);
            $container->set(StorageApiTokenFactory::class, $tokenFactory);
            $holder = $kernel->getContainer()->get('test.authenticator_holder');
            self::assertInstanceOf(ArrayObject::class, $holder);
            $authenticator = $holder[0];
            self::assertInstanceOf(StorageApiTokenAuthenticator::class, $authenticator);

            self::assertSame($token, $authenticator->authenticateToken(
                new StorageApiTokenAuth(passOnBearer: true),
                new RequestToken('kbc_at_token', RequestTokenType::Programmatic),
                $request,
            ));
        } finally {
            $kernel->shutdown();
            (new Filesystem())->remove($cacheDir);
        }
    }

    private function createKernelWithoutPassOnBearerEnabled(string $cacheDir): KernelInterface
    {
        return new class($cacheDir) extends KeboolaApiBundleTestingKernel {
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
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection\Compiler;

use Generator;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\ExportTestLoggerPass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Symfony\Component\DependencyInjection\ContainerBuilder;

class ExportTestLoggerPassTest extends TestCase
{
    public function testMakesTheLoggerPublicUnderItsOwnNameInTheTestEnvironment(): void
    {
        $container = $this->container('test');

        (new ExportTestLoggerPass())->process($container);

        self::assertTrue($container->getAlias(ExportTestLoggerPass::SERVICE_ID)->isPublic());
        self::assertSame('logger', (string) $container->getAlias(ExportTestLoggerPass::SERVICE_ID));
        self::assertFalse($container->getDefinition('logger')->isPublic());
    }

    public static function otherEnvironmentProvider(): Generator
    {
        yield 'prod' => ['prod'];
        yield 'dev' => ['dev'];
        yield 'a name that starts with test' => ['testing'];
    }

    #[DataProvider('otherEnvironmentProvider')]
    public function testChangesNothingInAnotherEnvironment(string $environment): void
    {
        $container = $this->container($environment);
        $definitions = $container->getDefinitions();
        $aliases = $container->getAliases();

        (new ExportTestLoggerPass())->process($container);

        self::assertEquals($definitions, $container->getDefinitions());
        self::assertEquals($aliases, $container->getAliases());
    }

    private function container(string $environment): ContainerBuilder
    {
        $container = new ContainerBuilder();
        $container->setParameter('kernel.environment', $environment);
        $container->register('logger', NullLogger::class)->setPublic(false);

        return $container;
    }
}

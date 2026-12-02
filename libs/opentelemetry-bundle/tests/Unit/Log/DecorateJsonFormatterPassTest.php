<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\DecorateJsonFormatterPass;
use Keboola\OpenTelemetryBundle\Log\TraceContextFormatterConfigurator;
use Monolog\Formatter\JsonFormatter;
use Monolog\Handler\TestHandler;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Reference;

class DecorateJsonFormatterPassTest extends TestCase
{
    public function testHandlerWithSetFormatterGetsTheConfigurator(): void
    {
        $container = $this->container();
        $formatter = $container->register('app.formatter', JsonFormatter::class);
        $formatterBefore = clone $formatter;
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('setFormatter', [new Reference('app.formatter')]);

        (new DecorateJsonFormatterPass())->process($container);

        $handler = $container->getDefinition('app.handler');
        self::assertEquals([['setFormatter', [new Reference('app.formatter')]]], $handler->getMethodCalls());
        self::assertEquals($formatterBefore, $container->getDefinition('app.formatter'));
        $configurator = $handler->getConfigurator();
        self::assertIsArray($configurator);
        self::assertInstanceOf(Definition::class, $configurator[0]);
        self::assertSame(TraceContextFormatterConfigurator::class, $configurator[0]->getClass());
        self::assertSame('__invoke', $configurator[1]);
        self::assertSame([], $configurator[0]->getArguments());
    }

    public function testConfiguratorOfTheHandlerIsKeptAsTheFirstStep(): void
    {
        $container = $this->container();
        $container->register('app.configurator', 'App\\Configurator');
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('setFormatter', [new Reference('app.formatter')])
            ->setConfigurator([new Reference('app.configurator'), '__invoke']);

        (new DecorateJsonFormatterPass())->process($container);

        $configurator = $container->getDefinition('app.handler')->getConfigurator();
        self::assertIsArray($configurator);
        self::assertInstanceOf(Definition::class, $configurator[0]);
        self::assertEquals([[new Reference('app.configurator'), '__invoke']], $configurator[0]->getArguments());
    }

    public function testRunningTwiceDoesNotNestTheConfigurator(): void
    {
        $container = $this->container();
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('setFormatter', [new Reference('app.formatter')]);

        (new DecorateJsonFormatterPass())->process($container);
        $first = $container->getDefinition('app.handler')->getConfigurator();
        (new DecorateJsonFormatterPass())->process($container);

        self::assertEquals($first, $container->getDefinition('app.handler')->getConfigurator());
    }

    public function testHandlerWithoutSetFormatterIsLeftAlone(): void
    {
        $container = $this->container();
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('pushProcessor', [new Reference('app.formatter')]);
        $container->register('app.other', TestHandler::class);

        (new DecorateJsonFormatterPass())->process($container);

        self::assertNull($container->getDefinition('app.handler')->getConfigurator());
        self::assertNull($container->getDefinition('app.other')->getConfigurator());
    }

    public function testNothingChangesWhenTurnedOff(): void
    {
        $container = $this->container(false);
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('setFormatter', [new Reference('app.formatter')]);

        (new DecorateJsonFormatterPass())->process($container);

        self::assertNull($container->getDefinition('app.handler')->getConfigurator());
    }

    private function container(bool $enabled = true): ContainerBuilder
    {
        $container = new ContainerBuilder();
        $container->setParameter(DecorateJsonFormatterPass::ENABLED_PARAMETER, $enabled);

        return $container;
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Generator;
use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\DecorateJsonFormatterPass;
use Keboola\OpenTelemetryBundle\Log\TraceContextFormatter;
use Monolog\Formatter\JsonFormatter;
use Monolog\Formatter\LineFormatter;
use Monolog\Handler\TestHandler;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Reference;

class DecorateJsonFormatterPassTest extends TestCase
{
    /**
     * @return Generator<string, array{string}>
     */
    public static function decoratedClassProvider(): Generator
    {
        yield 'Monolog JSON formatter' => [JsonFormatter::class];
        yield 'subclass' => [CustomJsonFormatter::class];
        yield 'class with another exception output' => [StringTraceJsonFormatter::class];
        yield 'class in a parameter' => ['%formatter_class%'];
    }

    #[DataProvider('decoratedClassProvider')]
    public function testFormatterReferenceOfSetFormatterIsDecorated(string $class): void
    {
        $container = $this->container();
        $container->setParameter('formatter_class', JsonFormatter::class);
        $formatter = $container->register('app.formatter', $class);
        $before = clone $formatter;
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('setFormatter', [new Reference('app.formatter')]);

        (new DecorateJsonFormatterPass())->process($container);

        $decorator = $container->getDefinition((string) $this->formatterOf($container, 'app.handler'));
        self::assertSame(TraceContextFormatter::class, $decorator->getClass());
        self::assertEquals([new Reference('app.formatter')], $decorator->getArguments());
        self::assertFalse($decorator->isPublic());
        self::assertEquals($before, $container->getDefinition('app.formatter'));
    }

    public function testFormatterOfSeveralHandlersIsDecoratedOnce(): void
    {
        $container = $this->container();
        $container->register('app.formatter', JsonFormatter::class);
        foreach (['one', 'two'] as $name) {
            $container->register('app.handler.' . $name, TestHandler::class)
                ->addMethodCall('setFormatter', [new Reference('app.formatter')]);
        }

        (new DecorateJsonFormatterPass())->process($container);

        self::assertEquals(
            $this->formatterOf($container, 'app.handler.one'),
            $this->formatterOf($container, 'app.handler.two'),
        );
        self::assertCount(
            1,
            array_filter(
                array_keys($container->getDefinitions()),
                static fn(string $id): bool => str_contains($id, 'trace_context_formatter'),
            ),
        );
    }

    public function testAliasOfAFormatterIsDecorated(): void
    {
        $container = $this->container();
        $container->register('app.formatter', JsonFormatter::class);
        $container->setAlias('app.alias', 'app.formatter');
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('setFormatter', [new Reference('app.alias')]);

        (new DecorateJsonFormatterPass())->process($container);

        $decorator = $container->getDefinition((string) $this->formatterOf($container, 'app.handler'));
        self::assertSame(TraceContextFormatter::class, $decorator->getClass());
    }

    public static function untouchedProvider(): Generator
    {
        yield 'line formatter' => [new Definition(LineFormatter::class)];
        yield 'class that does not exist' => [new Definition('App\\Missing\\Formatter')];
        yield 'no class' => [new Definition()];
        yield 'decorator' => [new Definition(TraceContextFormatter::class, [new Reference('app.inner')])];
    }

    #[DataProvider('untouchedProvider')]
    public function testOtherFormatterIsLeftAlone(Definition $formatter): void
    {
        $container = $this->container();
        $container->register('app.inner', JsonFormatter::class);
        $container->setDefinition('app.formatter', $formatter);
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('setFormatter', [new Reference('app.formatter')]);

        (new DecorateJsonFormatterPass())->process($container);

        self::assertEquals(
            [['setFormatter', [new Reference('app.formatter')]]],
            $container->getDefinition('app.handler')->getMethodCalls(),
        );
    }

    public function testMethodCallsThatAreNotFormatterReferencesAreLeftAlone(): void
    {
        $container = $this->container();
        $container->register('app.formatter', JsonFormatter::class);
        $calls = [
            ['setFormatter', [new JsonFormatter()]],
            ['setFormatter', [new Reference('app.missing')]],
            ['pushProcessor', [new Reference('app.formatter')]],
        ];
        $container->register('app.handler', TestHandler::class)->setMethodCalls($calls);

        (new DecorateJsonFormatterPass())->process($container);

        self::assertEquals($calls, $container->getDefinition('app.handler')->getMethodCalls());
    }

    public function testNothingChangesWhenTurnedOff(): void
    {
        $container = $this->container(false);
        $container->register('app.formatter', JsonFormatter::class);
        $container->register('app.handler', TestHandler::class)
            ->addMethodCall('setFormatter', [new Reference('app.formatter')]);

        (new DecorateJsonFormatterPass())->process($container);

        self::assertEquals(
            [['setFormatter', [new Reference('app.formatter')]]],
            $container->getDefinition('app.handler')->getMethodCalls(),
        );
    }

    private function formatterOf(ContainerBuilder $container, string $handlerId): Reference
    {
        /** @var list<array{0: string, 1: array<mixed>}> $calls */
        $calls = $container->getDefinition($handlerId)->getMethodCalls();
        self::assertCount(1, $calls);
        self::assertSame('setFormatter', $calls[0][0]);
        self::assertInstanceOf(Reference::class, $calls[0][1][0]);

        return $calls[0][1][0];
    }

    private function container(bool $enabled = true): ContainerBuilder
    {
        $container = new ContainerBuilder();
        $container->setParameter(DecorateJsonFormatterPass::ENABLED_PARAMETER, $enabled);

        return $container;
    }
}

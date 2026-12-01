<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Keboola\OpenTelemetryBundle\DependencyInjection\Compiler\WrapMessengerSerializersPass;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextSerializer;
use PHPUnit\Framework\TestCase;
use stdClass;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Reference;

class WrapMessengerSerializersPassTest extends TestCase
{
    public function testWrapsTheSerializerOfEveryTransport(): void
    {
        $container = $this->container(true);
        $this->addTransport($container, 'default', new Reference('messenger.default_serializer'));
        $this->addTransport($container, 'custom', new Reference('app.serializer'));
        $inline = new Definition(stdClass::class);
        $this->addTransport($container, 'inline', $inline);

        (new WrapMessengerSerializersPass())->process($container);

        self::assertEquals(
            new Definition(TraceContextSerializer::class, [new Reference('messenger.default_serializer')]),
            $container->getDefinition('messenger.transport.default')->getArgument(2),
        );
        self::assertEquals(
            new Definition(TraceContextSerializer::class, [new Reference('app.serializer')]),
            $container->getDefinition('messenger.transport.custom')->getArgument(2),
        );
        self::assertEquals(
            new Definition(TraceContextSerializer::class, [$inline]),
            $container->getDefinition('messenger.transport.inline')->getArgument(2),
        );
    }

    public function testLeavesTheTransportsAloneWhenThePropagationIsOff(): void
    {
        $container = $this->container(false);
        $this->addTransport($container, 'default', new Reference('messenger.default_serializer'));

        (new WrapMessengerSerializersPass())->process($container);

        self::assertEquals(
            new Reference('messenger.default_serializer'),
            $container->getDefinition('messenger.transport.default')->getArgument(2),
        );
    }

    public function testLeavesOtherReceiversAlone(): void
    {
        $container = $this->container(true);
        $arguments = ['dsn', [], new Reference('app.serializer')];
        // a transport of the application with a factory or arguments of its own
        $container->register('app.own_factory', stdClass::class)
            ->setFactory([new Reference('app.factory'), 'createTransport'])
            ->setArguments($arguments)
            ->addTag('messenger.receiver');
        $container->register('app.no_factory', stdClass::class)
            ->setArguments($arguments)
            ->addTag('messenger.receiver');
        $container->register('app.no_serializer', stdClass::class)
            ->setFactory([new Reference('messenger.transport_factory'), 'createTransport'])
            ->setArguments(['dsn', []])
            ->addTag('messenger.receiver');

        (new WrapMessengerSerializersPass())->process($container);

        self::assertEquals($arguments, $container->getDefinition('app.own_factory')->getArguments());
        self::assertEquals($arguments, $container->getDefinition('app.no_factory')->getArguments());
        self::assertEquals(['dsn', []], $container->getDefinition('app.no_serializer')->getArguments());
    }

    private function container(bool $propagation): ContainerBuilder
    {
        $container = new ContainerBuilder();
        $container->setParameter(WrapMessengerSerializersPass::ENABLED_PARAMETER, $propagation);

        return $container;
    }

    // as FrameworkBundle defines each transport of framework.messenger.transports
    private function addTransport(ContainerBuilder $container, string $name, Reference|Definition $serializer): void
    {
        $container->register('messenger.transport.' . $name, stdClass::class)
            ->setFactory([new Reference('messenger.transport_factory'), 'createTransport'])
            ->setArguments(['in-memory://', ['transport_name' => $name], $serializer])
            ->addTag('messenger.receiver', ['alias' => $name]);
    }
}

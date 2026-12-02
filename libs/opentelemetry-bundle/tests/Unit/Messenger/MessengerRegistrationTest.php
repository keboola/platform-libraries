<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Generator;
use Keboola\OpenTelemetryBundle\DependencyInjection\KeboolaOpenTelemetryExtension;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextListener;
use Keboola\OpenTelemetryBundle\Messenger\WorkerContextListener;
use Keboola\OpenTelemetryBundle\Messenger\WorkerUnitListener;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;

class MessengerRegistrationTest extends TestCase
{
    public static function configProvider(): Generator
    {
        $always = WorkerContextListener::class;
        yield 'nothing set' => [[], [$always, WorkerUnitListener::class, TraceContextListener::class], true];
        yield 'no flush' => [['enabled' => false], [$always, TraceContextListener::class], true];
        yield 'no propagation' => [['propagation' => false], [$always, WorkerUnitListener::class], false];
        yield 'both off' => [['enabled' => false, 'propagation' => false], [$always], false];
    }

    /**
     * @param array<string, bool> $messenger
     * @param list<class-string> $listeners
     */
    #[DataProvider('configProvider')]
    public function testRegistersTheListenersOfTheSettings(array $messenger, array $listeners, bool $propagation): void
    {
        $container = new ContainerBuilder();

        (new KeboolaOpenTelemetryExtension())->load([['app_name' => 'my-app', 'messenger' => $messenger]], $container);

        $registered = [];
        foreach (array_keys($container->findTaggedServiceIds('kernel.event_subscriber')) as $id) {
            $class = $container->getDefinition($id)->getClass();
            if (str_contains((string) $class, '\\Messenger\\')) {
                $registered[] = $class;
            }
        }
        self::assertSame($listeners, $registered);
        self::assertSame(
            $propagation,
            $container->getParameter('keboola_open_telemetry.messenger.propagation'),
        );
    }
}

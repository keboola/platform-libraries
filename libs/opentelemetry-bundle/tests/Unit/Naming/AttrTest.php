<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Naming;

use Keboola\OpenTelemetryBundle\DependencyInjection\Configuration;
use Keboola\OpenTelemetryBundle\Naming\Attr;
use PHPUnit\Framework\Attributes\PreserveGlobalState;
use PHPUnit\Framework\Attributes\RunInSeparateProcess;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Config\Definition\Processor;

class AttrTest extends TestCase
{
    public function testPrefixesTheNameWithTheAppName(): void
    {
        Attr::setAppName('my-app');

        self::assertSame('my-app.event', Attr::app('event'));
        self::assertSame('my-app.queue.depth', Attr::app('queue.depth'));
    }

    #[RunInSeparateProcess]
    #[PreserveGlobalState(false)]
    public function testUsesTheFallbackPrefixBeforeTheAppNameIsKnown(): void
    {
        self::assertSame('unknown_app.event', Attr::app('event'));
        self::assertSame('unknown_app.queue.depth', Attr::app('queue.depth'));
    }

    public function testFallbackPrefixIsAValidAppName(): void
    {
        $config = (new Processor())->processConfiguration(
            new Configuration(),
            [['app_name' => Attr::FALLBACK_APP_NAME]],
        );

        self::assertSame('unknown_app', $config['app_name']);
    }
}

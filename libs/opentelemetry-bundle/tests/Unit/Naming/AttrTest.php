<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Naming;

use Keboola\OpenTelemetryBundle\Naming\Attr;
use LogicException;
use PHPUnit\Framework\Attributes\PreserveGlobalState;
use PHPUnit\Framework\Attributes\RunInSeparateProcess;
use PHPUnit\Framework\TestCase;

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
    public function testFailsBeforeTheAppNameIsKnown(): void
    {
        $this->expectException(LogicException::class);
        $this->expectExceptionMessage('KeboolaOpenTelemetryBundle');

        Attr::app('event');
    }
}

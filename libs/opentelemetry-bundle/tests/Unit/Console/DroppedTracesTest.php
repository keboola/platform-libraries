<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Console\DroppedTraces;
use PHPUnit\Framework\Attributes\After;
use PHPUnit\Framework\Attributes\Before;
use PHPUnit\Framework\TestCase;

class DroppedTracesTest extends TestCase
{
    #[Before]
    #[After]
    protected function resetTraces(): void
    {
        DroppedTraces::reset();
    }

    public function testKeepsTheLastTracesOnly(): void
    {
        for ($i = 0; $i < DroppedTraces::LIMIT + 10; $i++) {
            DroppedTraces::add(sprintf('%032x', $i));
        }

        self::assertFalse(DroppedTraces::has(sprintf('%032x', 0)));
        self::assertFalse(DroppedTraces::has(sprintf('%032x', 9)));
        self::assertTrue(DroppedTraces::has(sprintf('%032x', 10)));
        self::assertTrue(DroppedTraces::has(sprintf('%032x', DroppedTraces::LIMIT + 9)));
    }

    public function testKeepsATraceThatIsAddedAgain(): void
    {
        DroppedTraces::add('a');
        DroppedTraces::add('a');

        self::assertTrue(DroppedTraces::has('a'));
    }
}

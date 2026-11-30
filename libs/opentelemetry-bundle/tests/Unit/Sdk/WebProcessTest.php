<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Keboola\OpenTelemetryBundle\Tests\Support\WebServer;
use OpenTelemetry\API\Common\Time\SystemClock;
use PHPUnit\Framework\TestCase;

class WebProcessTest extends TestCase
{
    public function testKeepsTheSdkClockOutsideTheCommandLine(): void
    {
        $server = new WebServer(__DIR__ . '/../../Support/app/web-clock.php', []);

        self::assertSame(SystemClock::class, file_get_contents($server->url()));
    }
}

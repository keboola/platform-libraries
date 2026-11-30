<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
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

    public function testDoesNotExportTheQueryOfARequestAsTheProcessCommand(): void
    {
        $collector = new Collector();
        $server = new WebServer(__DIR__ . '/../../Support/app/web-request.php', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
        ]);

        file_get_contents($server->url() . '/page?token=SECRET-CANARY-query');
        // the export runs after the response
        for ($attempt = 0; $attempt < 500 && $collector->requestPaths() === []; $attempt++) {
            usleep(10_000);
        }
        usleep(50_000);

        self::assertSame(['request'], $collector->spanNames());
        self::assertStringContainsString('process.runtime.name', $collector->payload());
        self::assertStringNotContainsString('SECRET-CANARY', $collector->payload());
    }
}

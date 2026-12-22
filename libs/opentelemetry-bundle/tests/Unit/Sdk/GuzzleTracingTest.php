<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\TestCase;

/**
 * The spans of the real Guzzle instrumentation, as a service exports them.
 */
class GuzzleTracingTest extends TestCase
{
    public function testExportsAFailedCallWithoutItsSecrets(): void
    {
        $collector = new Collector();
        $url = str_replace('http://', 'http://user:SECRET-CANARY-userinfo@', $collector->url())
            . '/fail/hook-path?sig=SECRET-CANARY-query';

        $process = PhpProcess::run('guzzle', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_EXPORTER_OTLP_ENDPOINT' => $collector->url(),
            'TEST_URL' => $url,
        ]);

        self::assertSame(0, $process->exitCode, $process->errorOutput);
        $spans = array_column($collector->spans(), null, 'name');
        self::assertEqualsCanonicalizing(['GET', 'handle'], array_keys($spans));
        self::assertSame($collector->url() . '/fail/hook-path?sig=[redacted]', $spans['GET']['attributes']['url.full']);
        self::assertSame('/fail/hook-path', $spans['GET']['attributes']['url.path']);
        self::assertSame('[redacted]', $spans['GET']['status']['message'] ?? null);
        self::assertStringContainsString($collector->url(), $spans['handle']['status']['message'] ?? '');
        // the body excerpt in the message is not a URL: it stays on the span that is not the client's
        $payload = json_encode($spans['GET'], JSON_THROW_ON_ERROR);
        self::assertStringNotContainsString('SECRET-CANARY', $payload);
        $payload = json_encode($spans['handle'], JSON_THROW_ON_ERROR);
        self::assertStringNotContainsString('SECRET-CANARY-userinfo', $payload);
        self::assertStringNotContainsString('hook-path', $payload);
        self::assertStringNotContainsString('SECRET-CANARY-query', $payload);
        self::assertStringContainsString('SECRET-CANARY-body', $payload);
    }
}

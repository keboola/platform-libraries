<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Testing;

use Keboola\OpenTelemetryBundle\Testing\SeededCanaryTestCase;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;

/**
 * The URL of an outgoing call, as the real HTTP client instrumentations record it and a service exports it.
 */
class ClientUrlExportTest extends SeededCanaryTestCase
{
    public function testAnOutgoingCallKeepsThePathOfItsUrl(): void
    {
        $target = new Collector();
        $password = $this->canary('password');
        $signature = $this->canary('signature');
        $url = str_replace('http://', 'http://user:' . $password . '@', $target->url())
            . '/apps/123?page=2&sig=' . $signature . '#top';

        $run = $this->runPhp(
            [dirname(__DIR__, 2) . '/Support/app/client-url.php'],
            ['OTEL_PHP_AUTOLOAD_ENABLED' => 'true', 'TEST_URL' => $url],
        );

        self::assertSame(0, $run->exitCode, $run->errorOutput);
        $attributes = [];
        foreach ($this->exportedTraces() as $request) {
            foreach ($request->getResourceSpans() as $resourceSpans) {
                foreach ($resourceSpans->getScopeSpans() as $scopeSpans) {
                    foreach ($scopeSpans->getSpans() as $span) {
                        foreach ($span->getAttributes() as $attribute) {
                            $attributes[$span->getName()][$attribute->getKey()]
                                = $attribute->getValue()?->getStringValue();
                        }
                    }
                }
            }
        }
        $expected = $target->url() . '/apps/123?page=2&sig=[redacted]#top';
        self::assertSame($expected, $attributes['GET']['url.full'] ?? null);
        self::assertSame($expected, $attributes['POST']['url.full'] ?? null);
        self::assertSame('/apps/123', $attributes['GET']['url.path'] ?? null);
        $this->assertNoCanaryExported();
    }
}

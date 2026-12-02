<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use PHPUnit\Framework\Attributes\DataProvider;

class RequestTest extends WebServerTestCase
{
    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testExportsOnceAndOnlyAfterTheWorkOfTheRequest(string $sapi): void
    {
        $collector = new Collector();
        $server = self::server($sapi, self::tracing($collector->url()) + [
            'COLLECTOR_DIRECTORY' => $collector->directory(),
        ]);

        $response = $this->get($server, '/many');

        self::assertSame(200, $response['status'], $response['body'] . $server->log());
        $names = [
            ApacheServer::MOD_PHP => 'apache2handler',
            ApacheServer::FPM => 'fpm-fcgi',
            FrankenPhpServer::SAPI => 'frankenphp',
        ];
        self::assertSame($names[$sapi], $response['json']['sapi']);
        self::assertSame(0, $response['json']['requestsDuringWork']);
        $this->waitForExports($collector, 1);
        self::assertCount(601, $collector->spans());
        $server = array_column($collector->spans(), null, 'name')['GET /many'];
        self::assertSame('SPAN_KIND_SERVER', $server['kind']);
        self::assertSame('io.opentelemetry.contrib.php.symfony', $server['scope']);
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testMarksTheSpansOfARequestThatEndsWithAFatalError(string $sapi): void
    {
        $collector = new Collector();
        $server = self::server($sapi, self::tracing($collector->url()), processes: 1);

        $response = $this->get($server, '/fatal');

        self::assertSame(500, $response['status'], $response['body'] . $server->log());
        $this->waitForExports($collector, 1);
        $failed = ['message' => 'PHP fatal error E_ERROR', 'code' => 'STATUS_CODE_ERROR'];
        $statuses = array_column($collector->spans(), 'status', 'name');
        ksort($statuses);
        self::assertEquals(['GET' => $failed, 'work' => $failed], $statuses);

        self::assertSame(200, $this->get($server, '/ok')['status']);
        $this->waitForExports($collector, 2);
        self::assertSame([], array_column($collector->spans(), 'status', 'name')['GET /ok']);
    }

    /**
     * The package turns #[WithSpan] on while Composer loads it, which in a web server is in every request.
     *
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testTracesAMarkedMethodInEveryRequestOfAProcess(string $sapi): void
    {
        $collector = new Collector();
        $server = self::server($sapi, self::tracing($collector->url()), processes: 1);

        foreach ([1, 2] as $request) {
            $response = $this->get($server, '/with-span');
            self::assertSame(200, $response['status'], $response['body'] . $server->log());
            $this->waitForExports($collector, $request);
        }

        $spans = $collector->spans();
        self::assertEqualsCanonicalizing(
            ['GET /with-span', 'attribute work', 'GET /with-span', 'attribute work'],
            array_column($spans, 'name'),
        );
        foreach ($spans as $span) {
            if ($span['name'] !== 'attribute work') {
                continue;
            }
            self::assertSame('keboola.opentelemetry_bundle.with_span', $span['scope']);
            self::assertSame('the work failed', $span['status']['message'] ?? null);
        }
        self::assertStringNotContainsString('OpenTelemetry', $server->log());
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testSetsUpNoSdkForAnExcludedUrl(string $sapi): void
    {
        $collector = new Collector();
        $server = self::server($sapi, self::tracing($collector->url()) + [
            'OTEL_PHP_EXCLUDED_URLS' => 'health-check',
        ]);

        $excluded = $this->get($server, '/health-check');

        self::assertSame(200, $excluded['status'], $excluded['body'] . $server->log());
        self::assertSame('OpenTelemetry\API\Trace\NoopTracerProvider', $excluded['json']['tracerProvider']);
        self::assertFalse($excluded['json']['sdkTracerProviderLoaded']);
        $this->waitForExports($collector, 0);
        self::assertStringNotContainsString('OpenTelemetry', $server->log());

        $other = $this->get($server, '/ok');
        self::assertSame('OpenTelemetry\SDK\Trace\TracerProvider', $other['json']['tracerProvider']);
        $this->waitForExports($collector, 1);
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testTheNextRequestOfAProcessStartsClean(string $sapi): void
    {
        $collector = new Collector();
        // without assertions, as in production: they would report the leaked scope in the response
        $server = self::server($sapi, self::tracing($collector->url()), ['zend.assertions=-1'], processes: 1);

        $first = $this->get($server, '/leak', [
            'traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00',
        ]);
        $this->waitForExports($collector, 1);
        $second = $this->get($server, '/ok');
        $this->waitForExports($collector, 2);

        self::assertSame($first['json']['pid'], $second['json']['pid']);
        self::assertSame($first['json']['thread'], $second['json']['thread']);
        $root = array_column($collector->spans(), null, 'name')['GET /ok'];
        self::assertSame('', $root['parentSpanId']);
        self::assertNotSame(
            base64_encode((string) hex2bin('0af7651916cd43dd8448eb211c80319c')),
            $root['traceId'],
        );
    }

    public function testPhpFpmThatClearsTheEnvironmentTracesNothing(): void
    {
        $collector = new Collector();
        $server = new ApacheServer(ApacheServer::FPM, self::tracing($collector->url()), fpmClearsEnvironment: true);

        $response = $this->get($server, '/ok');

        self::assertSame(200, $response['status'], $response['body'] . $server->log());
        self::assertSame('OpenTelemetry\API\Trace\NoopTracerProvider', $response['json']['tracerProvider']);
        $this->waitForExports($collector, 0);
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpWebServer;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * The settings of #[WithSpan] that a web server gives to PHP, which get_cfg_var() does not see (record 0011).
 */
class WithSpanSettingsTest extends WebServerTestCase
{
    private const ENABLED = 'opentelemetry.attr_hooks_enabled';
    private const PRE = 'opentelemetry.attr_pre_handler_function';
    private const POST = 'opentelemetry.attr_post_handler_function';
    private const OWN_HANDLERS = [
        'Keboola\OpenTelemetryBundle\Tracing\withSpanPre',
        'Keboola\OpenTelemetryBundle\Tracing\withSpanPost',
    ];
    private const SDK_HANDLERS = [
        'OpenTelemetry\API\Instrumentation\WithSpanHandler::pre',
        'OpenTelemetry\API\Instrumentation\WithSpanHandler::post',
    ];
    private const PACKAGE_SCOPE = 'keboola.opentelemetry_bundle.with_span';
    private const SDK_SCOPE = 'io.opentelemetry.php.with-span';
    private const WARNING = 'The handlers of #[WithSpan] of the package cannot be set';

    public static function settingProvider(): Generator
    {
        foreach ([ApacheServer::MOD_PHP, ApacheServer::FPM] as $sapi) {
            yield $sapi . ', php_value Off is overridden' => [
                $sapi,
                [['php_value', self::ENABLED, 'Off']],
                self::OWN_HANDLERS,
                self::PACKAGE_SCOPE,
                false,
            ];
            yield $sapi . ', php_admin_value Off wins' => [
                $sapi,
                [['php_admin_value', self::ENABLED, 'Off']],
                self::OWN_HANDLERS,
                null,
                false,
            ];
            yield $sapi . ', php_value of a handler is overridden' => [
                $sapi,
                [['php_value', self::PRE, self::SDK_HANDLERS[0]]],
                self::OWN_HANDLERS,
                self::PACKAGE_SCOPE,
                false,
            ];
            yield $sapi . ', php_admin_value of the handler before the call' => [
                $sapi,
                [['php_admin_value', self::PRE, self::SDK_HANDLERS[0]]],
                self::SDK_HANDLERS,
                self::SDK_SCOPE,
                true,
            ];
            yield $sapi . ', php_admin_value of the handler after the call' => [
                $sapi,
                [['php_admin_value', self::POST, self::SDK_HANDLERS[1]]],
                self::SDK_HANDLERS,
                self::SDK_SCOPE,
                true,
            ];
        }
    }

    public static function frankenPhpSettingProvider(): Generator
    {
        yield 'no setting' => [[], [], self::OWN_HANDLERS, self::PACKAGE_SCOPE];
        yield 'php_ini of the Caddyfile Off wins' => [[[self::ENABLED, 'Off']], [], self::OWN_HANDLERS, null];
        yield 'php_ini of the Caddyfile of a handler' => [
            [[self::PRE, self::SDK_HANDLERS[0]]],
            [],
            self::SDK_HANDLERS,
            self::SDK_SCOPE,
        ];
        yield 'an ini file Off wins' => [[], [self::ENABLED . '=Off'], self::OWN_HANDLERS, null];
    }

    /**
     * Both ways to set PHP under FrankenPHP count as php.ini: the package keeps what they set, and warns of nothing.
     *
     * @param list<array{string, string}> $phpIni
     * @param list<string> $iniSettings
     * @param list<string> $handlers
     * @param string|null $scope of the span of the marked method, null for none
     */
    #[DataProvider('frankenPhpSettingProvider')]
    public function testKeepsTheSettingsOfFrankenPhp(
        array $phpIni,
        array $iniSettings,
        array $handlers,
        ?string $scope,
    ): void {
        $collector = new Collector();
        $server = new FrankenPhpServer(
            self::tracing($collector->url()),
            $iniSettings,
            threads: 1,
            phpIni: $phpIni,
        );

        $this->assertWithSpanInTwoRequests($server, $collector, $handlers, $scope, false);
    }

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM $sapi
     * @param list<array{'php_value'|'php_admin_value', string, string}> $settings
     * @param list<string> $handlers
     * @param string|null $scope of the span of the marked method, null for none
     */
    #[DataProvider('settingProvider')]
    public function testKeepsThePairOfHandlersWhole(
        string $sapi,
        array $settings,
        array $handlers,
        ?string $scope,
        bool $warns,
    ): void {
        $collector = new Collector();
        $server = new ApacheServer(
            $sapi,
            self::tracing($collector->url()),
            processes: 1,
            phpSettings: $settings,
        );

        $this->assertWithSpanInTwoRequests($server, $collector, $handlers, $scope, $warns);
    }

    /**
     * @param list<string> $handlers
     */
    private function assertWithSpanInTwoRequests(
        PhpWebServer $server,
        Collector $collector,
        array $handlers,
        ?string $scope,
        bool $warns,
    ): void {
        // the second request of the process shows what the first one has left
        foreach ([1, 2] as $request) {
            $response = $this->get($server, '/with-span');
            self::assertSame(200, $response['status'], $response['body'] . $server->log());
            self::assertSame($handlers, $response['json']['handlers']);
            self::assertFalse($response['json']['spanLeft'], $server->log());
            $this->waitForExports($collector, $request);
        }

        $marked = array_values(array_filter(
            $collector->spans(),
            static fn(array $span): bool => $span['name'] === 'attribute work',
        ));
        self::assertSame($scope === null ? [] : [$scope, $scope], array_column($marked, 'scope'));
        self::assertSame($warns, str_contains($server->log(), self::WARNING), $server->log());
    }
}

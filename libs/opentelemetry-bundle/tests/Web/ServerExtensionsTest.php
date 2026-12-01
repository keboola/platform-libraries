<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use PHPUnit\Framework\Attributes\DataProvider;

class ServerExtensionsTest extends ApacheTestCase
{
    private const REQUIRED = ['apcu', 'opentelemetry', 'pcntl', 'pdo_mysql', 'protobuf', 'sockets'];

    /** PHP builds readline into the command line and PHP-FPM binaries of the image, not into mod_php. */
    private const COMMAND_LINE_ONLY = ['readline'];

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testTheServerLoadsTheExtensionsOfTheCommandLine(string $sapi): void
    {
        $collector = new Collector();
        $server = new ApacheServer($sapi, self::tracing($collector->url()));

        $response = $this->get($server, '/plain.php');

        $extensions = $response['json']['extensions'] ?? null;
        self::assertIsArray($extensions, $response['body'] . $server->log());
        $extensions = array_filter($extensions, is_string(...));
        self::assertSame([], array_values(array_diff(self::REQUIRED, $extensions)));
        self::assertSame(
            [],
            array_values(array_diff(get_loaded_extensions(), $extensions, self::COMMAND_LINE_ONLY)),
        );
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Web;

use Keboola\OpenTelemetryBundle\Tests\Support\ApacheServer;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\Extensions;
use Keboola\OpenTelemetryBundle\Tests\Support\FrankenPhpServer;
use PHPUnit\Framework\Attributes\DataProvider;

class ServerExtensionsTest extends WebServerTestCase
{
    private const REQUIRED = ['apcu', 'opentelemetry', 'pcntl', 'pdo_mysql', 'sockets'];

    /** PHP builds readline into the command line and PHP-FPM binaries of the image, not into mod_php. */
    private const COMMAND_LINE_ONLY = ['readline'];

    /**
     * @param ApacheServer::MOD_PHP|ApacheServer::FPM|FrankenPhpServer::SAPI $sapi
     */
    #[DataProvider('sapiProvider')]
    public function testTheServerLoadsTheExtensionsOfTheCommandLine(string $sapi): void
    {
        $collector = new Collector();
        $server = self::server($sapi, self::tracing($collector->url()));

        $response = $this->get($server, '/plain.php');

        $extensions = $response['json']['extensions'] ?? null;
        self::assertIsArray($extensions, $response['body'] . $server->log());
        // FrankenPHP needs a thread-safe PHP, with builds of the extensions of its own
        self::assertSame($sapi === FrankenPhpServer::SAPI, $response['json']['zts']);
        $extensions = array_filter($extensions, is_string(...));
        $required = Extensions::isProtobufExpected() ? [...self::REQUIRED, 'protobuf'] : self::REQUIRED;
        self::assertSame(
            Extensions::isProtobufExpected(),
            in_array('protobuf', $extensions, true),
            'The server must load protobuf exactly when the job has it',
        );
        self::assertSame(
            [],
            array_values(array_diff($required, $extensions)),
            "Extensions that the server does not load. For FrankenPHP, check the copy list of docker/Dockerfile:\n"
                . $server->log(),
        );
        self::assertSame(
            [],
            array_values(array_diff(get_loaded_extensions(), $extensions, self::COMMAND_LINE_ONLY)),
        );
    }
}

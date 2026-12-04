<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Integration;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Extensions;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class EnvironmentTest extends TestCase
{
    public static function extensionProvider(): Generator
    {
        yield 'opentelemetry' => ['opentelemetry'];
        yield 'apcu' => ['apcu'];
        yield 'pcntl' => ['pcntl'];
        yield 'sockets' => ['sockets'];
        yield 'pdo_mysql' => ['pdo_mysql'];
    }

    #[DataProvider('extensionProvider')]
    public function testExtensionIsLoaded(string $extension): void
    {
        self::assertTrue(extension_loaded($extension), sprintf('Extension "%s" is not loaded', $extension));
    }

    public function testProtobufIsLoadedExceptInTheJobWithoutIt(): void
    {
        self::assertSame(
            Extensions::isProtobufExpected(),
            extension_loaded('protobuf'),
            'The job without protobuf (TEST_WITHOUT_PROTOBUF=1) must not load it, every other job must',
        );
    }

    public function testApcuIsEnabledInCli(): void
    {
        self::assertSame('1', ini_get('apc.enable_cli'));
    }

    public function testRoadRunnerIsAvailable(): void
    {
        exec('rr --version 2>&1', $output, $exitCode);

        self::assertSame(0, $exitCode, implode("\n", $output));
    }

    public static function serverCommandProvider(): Generator
    {
        yield 'Apache' => ['apache2 -v'];
        yield 'PHP-FPM' => ['php-fpm -v'];
        yield 'FrankenPHP' => ['frankenphp version'];
    }

    #[DataProvider('serverCommandProvider')]
    public function testWebServerIsAvailable(string $command): void
    {
        exec($command . ' 2>&1', $output, $exitCode);

        self::assertSame(0, $exitCode, implode("\n", $output));
    }

    public function testDatabaseIsReachable(): void
    {
        $connection = new PDO(
            sprintf(
                'mysql:host=%s;port=%s;dbname=%s',
                getenv('TEST_DATABASE_HOST'),
                getenv('TEST_DATABASE_PORT'),
                getenv('TEST_DATABASE_DB'),
            ),
            (string) getenv('TEST_DATABASE_USER'),
            (string) getenv('TEST_DATABASE_PASSWORD'),
        );

        $statement = $connection->query('SELECT 1');

        self::assertNotFalse($statement);
        self::assertSame(1, $statement->fetchColumn());
    }
}

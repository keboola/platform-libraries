<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit;

use Generator;
use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\Container;

class ExportCheckBootTest extends TestCase
{
    private string $file;

    protected function setUp(): void
    {
        $file = tempnam(sys_get_temp_dir(), 'boot-');
        self::assertNotFalse($file);
        $this->file = $file;
    }

    protected function tearDown(): void
    {
        putenv('KBC_OTEL_EXPORT_CHECK_FILE');
        unlink($this->file);
    }

    public function testSaysThatItBootedInTheTestEnvironmentWhenTheExportTestAsks(): void
    {
        putenv('KBC_OTEL_EXPORT_CHECK_FILE=' . $this->file);

        $this->boot('test');

        self::assertSame('booted', file_get_contents($this->file));
    }

    public static function otherEnvironmentProvider(): Generator
    {
        yield 'prod' => ['prod'];
        yield 'dev' => ['dev'];
        yield 'a name that starts with test' => ['testing'];
    }

    #[DataProvider('otherEnvironmentProvider')]
    public function testWritesNothingInAnotherEnvironment(string $environment): void
    {
        putenv('KBC_OTEL_EXPORT_CHECK_FILE=' . $this->file);

        $this->boot($environment);

        self::assertSame('', file_get_contents($this->file));
    }

    public function testWritesNothingWhenNobodyAsks(): void
    {
        $this->boot('test');

        self::assertSame('', file_get_contents($this->file));
    }

    public function testBootsWhenTheFileCannotBeWritten(): void
    {
        putenv('KBC_OTEL_EXPORT_CHECK_FILE=' . $this->file . '/not-a-directory');

        $this->boot('test');

        self::assertSame('', file_get_contents($this->file));
    }

    // no other parameter: a container that is older than the bundle
    private function boot(string $environment): void
    {
        $container = new Container();
        $container->setParameter('kernel.environment', $environment);
        $bundle = new KeboolaOpenTelemetryBundle();
        $bundle->setContainer($container);

        $bundle->boot();
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Log;

use Generator;
use Monolog\Logger;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Filesystem\Filesystem;

class LoggingTest extends TestCase
{
    use ActiveSpan;

    private const OTHER_TRACE_ID = '4bf92f3577b34da6a3ce929d0e0e4736';
    private const OTHER_SPAN_ID = '00f067aa0ba902b7';

    private string $workDir;
    private ?LoggingTestKernel $kernel = null;
    private ?Logger $logger = null;

    protected function setUp(): void
    {
        parent::setUp();

        $this->workDir = sys_get_temp_dir() . '/' . uniqid('otel-bundle-logs-', true);
        (new Filesystem())->mkdir($this->workDir);
    }

    protected function tearDown(): void
    {
        // flushes the buffers now, not at process shutdown when the work directory is gone
        $this->logger?->close();
        $this->kernel?->shutdown();
        (new Filesystem())->remove($this->workDir);

        parent::tearDown();
    }

    public static function channelProvider(): Generator
    {
        yield 'default channel' => ['monolog.logger'];
        yield 'custom channel' => ['monolog.logger.audit'];
    }

    #[DataProvider('channelProvider')]
    public function testFingersCrossedHandlerWritesIdsFromLogTime(string $loggerId): void
    {
        $logger = $this->bootLogger($loggerId);

        $this->inSpan(fn() => $logger->info('first'));
        // the error flushes both records while another span is active
        $this->inSpan(fn() => $logger->error('second'), self::OTHER_TRACE_ID, self::OTHER_SPAN_ID);

        self::assertSame(
            [
                ['first', self::TRACE_ID, self::SPAN_ID],
                ['second', self::OTHER_TRACE_ID, self::OTHER_SPAN_ID],
            ],
            $this->readLines('fingers_crossed'),
        );
    }

    #[DataProvider('channelProvider')]
    public function testBufferHandlerWritesIdsFromLogTime(string $loggerId): void
    {
        $logger = $this->bootLogger($loggerId);

        $this->inSpan(fn() => $logger->info('in span'));
        $logger->info('outside span');
        self::assertSame([], $this->readLines('buffer'));

        $this->inSpan(fn() => $logger->close(), self::OTHER_TRACE_ID, self::OTHER_SPAN_ID);

        self::assertSame(
            [
                ['in span', self::TRACE_ID, self::SPAN_ID],
                ['outside span', null, null],
            ],
            $this->readLines('buffer'),
        );
    }

    public function testProcessorCanBeTurnedOff(): void
    {
        $logger = $this->bootLogger('monolog.logger', ['logs' => ['processor' => false]]);

        $this->inSpan(function () use ($logger): void {
            $logger->info('in span');
            $logger->close();
        });

        self::assertSame([['in span', null, null]], $this->readLines('buffer'));
    }

    /**
     * @param array<string, mixed> $bundleConfig
     */
    private function bootLogger(string $loggerId, array $bundleConfig = []): Logger
    {
        $this->kernel = new LoggingTestKernel(['app_name' => 'my-app'] + $bundleConfig, $this->workDir);
        $this->kernel->boot();

        $logger = $this->kernel->getContainer()->get($loggerId);
        self::assertInstanceOf(Logger::class, $logger);
        $this->logger = $logger;

        return $logger;
    }

    /**
     * @return list<array{mixed, mixed, mixed}> message, root trace_id and root span_id of every written line
     */
    private function readLines(string $handlerType): array
    {
        self::assertNotNull($this->kernel);
        $path = $this->kernel->getOutputPath($handlerType);
        if (!is_file($path)) {
            return [];
        }

        $lines = [];
        foreach (explode("\n", trim((string) file_get_contents($path))) as $line) {
            $decoded = json_decode($line, true, flags: JSON_THROW_ON_ERROR);
            self::assertIsArray($decoded);
            $lines[] = [$decoded['message'], $decoded['trace_id'] ?? null, $decoded['span_id'] ?? null];
        }

        return $lines;
    }
}

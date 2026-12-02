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
    private const CHANNELS = ['default channel' => 'app', 'listed channel' => 'audit', 'tagged channel' => 'tagged'];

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

    public static function fingersCrossedProvider(): Generator
    {
        foreach (self::CHANNELS as $name => $channel) {
            yield $name . ', flush outside any span' => [$channel, false];
            yield $name . ', flush inside another span' => [$channel, true];
        }
    }

    #[DataProvider('fingersCrossedProvider')]
    public function testFingersCrossedHandlerWritesIdsFromLogTime(string $channel, bool $flushInSpan): void
    {
        $logger = $this->bootLogger($channel);

        $this->inSpan(fn() => $logger->info('first'));
        // the error flushes both records
        $flush = fn() => $logger->error('second');
        $flushInSpan ? $this->inSpan($flush, self::OTHER_TRACE_ID, self::OTHER_SPAN_ID) : $flush();

        self::assertSame(
            [
                ['first', self::TRACE_ID, self::SPAN_ID],
                $flushInSpan ? ['second', self::OTHER_TRACE_ID, self::OTHER_SPAN_ID] : ['second', null, null],
            ],
            $this->readLines('fingers_crossed'),
        );
    }

    public static function flushOnCloseProvider(): Generator
    {
        foreach (['buffer', 'deduplication'] as $handlerType) {
            foreach (self::CHANNELS as $name => $channel) {
                yield $handlerType . ', ' . $name . ', flush outside any span' => [$handlerType, $channel, false];
                yield $handlerType . ', ' . $name . ', flush inside another span' => [$handlerType, $channel, true];
            }
        }
    }

    #[DataProvider('flushOnCloseProvider')]
    public function testHandlerFlushedOnCloseWritesIdsFromLogTime(
        string $handlerType,
        string $channel,
        bool $flushInSpan,
    ): void {
        $logger = $this->bootLogger($channel);

        $this->inSpan(fn() => $logger->info('in span'));
        $logger->info('outside span');
        self::assertSame([], $this->readLines($handlerType));

        $flush = fn() => $logger->close();
        $flushInSpan ? $this->inSpan($flush, self::OTHER_TRACE_ID, self::OTHER_SPAN_ID) : $flush();

        self::assertSame(
            [
                ['in span', self::TRACE_ID, self::SPAN_ID],
                ['outside span', null, null],
            ],
            $this->readLines($handlerType),
        );
    }

    public function testProcessorCanBeTurnedOff(): void
    {
        $logger = $this->bootLogger('app', ['logs' => ['processor' => false]]);

        $this->inSpan(function () use ($logger): void {
            $logger->info('in span');
            $logger->close();
        });

        self::assertSame([['in span', null, null]], $this->readLines('buffer'));
    }

    /**
     * @param array<string, mixed> $bundleConfig
     */
    private function bootLogger(string $channel, array $bundleConfig = []): Logger
    {
        $this->kernel = new LoggingTestKernel(['app_name' => 'my-app'] + $bundleConfig, $this->workDir);
        $this->kernel->boot();
        $container = $this->kernel->getContainer();

        if ($channel === 'tagged') {
            $holder = $container->get(LoggerHolder::class);
            self::assertInstanceOf(LoggerHolder::class, $holder);
            $logger = $holder->logger;
        } else {
            $logger = $container->get($channel === 'app' ? 'monolog.logger' : 'monolog.logger.' . $channel);
        }

        self::assertInstanceOf(Logger::class, $logger);
        self::assertSame($channel, $logger->getName());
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

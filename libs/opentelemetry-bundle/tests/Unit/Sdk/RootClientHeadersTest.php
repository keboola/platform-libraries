<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use Keboola\OpenTelemetryBundle\Tests\Support\WebServer;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Filesystem\Filesystem;

/**
 * The requests of the real libraries, seen by a server. The `console` exporter does not filter, so nothing here depends
 * on the export backstop of record 0043.
 */
class RootClientHeadersTest extends TestCase
{
    private string $directory;

    protected function setUp(): void
    {
        $this->directory = sys_get_temp_dir() . '/headers-' . bin2hex(random_bytes(6));
        mkdir($this->directory);
    }

    protected function tearDown(): void
    {
        (new Filesystem())->remove($this->directory);
    }

    public function testCallsWithoutASpanSendNoTraceparentAndMakeNoSpan(): void
    {
        $process = $this->callServer();

        foreach (['guzzle-sync', 'guzzle-async', 'symfony'] as $path) {
            self::assertArrayNotHasKey('traceparent', $this->headers($path), $path);
        }
        self::assertSame(['messengerHeaders' => []], $this->printed($process));
        // only the two calls inside the job make a span; the five calls without a span make none
        self::assertSame(['GET', 'GET'], $this->clientSpanNames($process->output));
    }

    public function testCallsInsideASpanSendTheTraceparent(): void
    {
        $this->callServer();

        foreach (['guzzle-in-job', 'symfony-in-job'] as $path) {
            self::assertArrayHasKey('traceparent', $this->headers($path), $path);
        }
    }

    private function callServer(): PhpProcess
    {
        $server = new WebServer(
            dirname(__DIR__, 2) . '/Support/app/header-router.php',
            ['HEADERS_DIRECTORY' => $this->directory],
        );
        $process = PhpProcess::run('root-client-headers', [
            'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
            'OTEL_TRACES_EXPORTER' => 'console',
            'TEST_URL' => $server->url(),
        ]);
        self::assertSame(0, $process->exitCode, $process->errorOutput);

        return $process;
    }

    /**
     * @return array<string, mixed>
     */
    private function headers(string $path): array
    {
        $file = $this->directory . '/' . $path . '.json';
        self::assertFileExists($file);
        $headers = json_decode((string) file_get_contents($file), true);
        self::assertIsArray($headers);

        /** @var array<string, mixed> $headers */
        return $headers;
    }

    /**
     * @return array<string, mixed>
     */
    private function printed(PhpProcess $process): array
    {
        self::assertSame(1, preg_match('/^RESULT:(.*)$/m', $process->errorOutput, $match), $process->errorOutput);
        $result = json_decode($match[1], true);
        self::assertIsArray($result);

        /** @var array<string, mixed> $result */
        return $result;
    }

    /**
     * @return list<string>
     */
    private function clientSpanNames(string $output): array
    {
        preg_match_all('/"name":\s*"([^"]+)"/', $output, $matches);

        return array_values(array_filter(
            $matches[1],
            static fn(string $name): bool => str_starts_with($name, 'GET'),
        ));
    }
}

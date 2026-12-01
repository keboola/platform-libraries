<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Testing;

use RuntimeException;

/**
 * An OTLP/HTTP receiver on this host, in a PHP built-in web server. It keeps every request it gets.
 *
 * @internal
 */
class OtlpReceiver
{
    /** @var resource */
    private $process;
    private readonly string $directory;
    private readonly string $address;

    public function __construct()
    {
        $this->directory = sys_get_temp_dir() . '/otlp-receiver-' . bin2hex(random_bytes(8));
        if (!mkdir($this->directory, 0700)) {
            throw new RuntimeException('Cannot create ' . $this->directory);
        }
        $this->address = self::findFreeAddress();

        $log = ['file', $this->directory . '/server.log', 'a'];
        $process = proc_open(
            [PHP_BINARY, '-S', $this->address, __DIR__ . '/otlp-receiver.php'],
            [1 => $log, 2 => $log],
            $pipes,
            null,
            ['PATH' => (string) getenv('PATH'), 'KEBOOLA_OTLP_RECEIVER_DIRECTORY' => $this->directory],
        );
        if ($process === false) {
            throw new RuntimeException('Cannot start the OTLP receiver');
        }
        $this->process = $process;
        $this->waitUntilListening();
    }

    public function __destruct()
    {
        proc_terminate($this->process);
        proc_close($this->process);
        foreach (glob($this->directory . '/*') ?: [] as $file) {
            unlink($file);
        }
        rmdir($this->directory);
    }

    public function url(): string
    {
        return 'http://' . $this->address;
    }

    /**
     * @return list<array{path: string, body: string}> the requests received so far, the oldest first
     */
    public function requests(): array
    {
        $files = glob($this->directory . '/*.request') ?: [];
        sort($files);

        return array_map(
            static fn(string $file): array => [
                'path' => rawurldecode(explode('-', basename($file, '.request'), 2)[1]),
                'body' => (string) file_get_contents($file),
            ],
            $files,
        );
    }

    private static function findFreeAddress(): string
    {
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        if ($socket === false) {
            throw new RuntimeException('Cannot find a free port');
        }
        $address = (string) stream_socket_get_name($socket, false);
        fclose($socket);

        return $address;
    }

    private function waitUntilListening(): void
    {
        for ($attempt = 0; $attempt < 500; $attempt++) {
            $connection = @stream_socket_client('tcp://' . $this->address);
            if ($connection !== false) {
                fclose($connection);

                return;
            }
            usleep(10_000);
        }

        throw new RuntimeException(sprintf(
            "The OTLP receiver does not listen:\n%s",
            (string) @file_get_contents($this->directory . '/server.log'),
        ));
    }
}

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

    /**
     * @param string|null $address host and port; a free port of this host by default
     */
    public function __construct(?string $address = null)
    {
        $this->directory = sys_get_temp_dir() . '/otlp-receiver-' . bin2hex(random_bytes(8));
        if (!mkdir($this->directory, 0700)) {
            throw new RuntimeException('Cannot create ' . $this->directory);
        }
        $this->address = $address ?? self::findFreeAddress();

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
        try {
            $this->waitUntilListening();
        } catch (RuntimeException $e) {
            // PHP calls no destructor then, and a server left behind could still bind the port
            $this->stop();

            throw $e;
        }
    }

    public function __destruct()
    {
        $this->stop();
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

    private function stop(): void
    {
        proc_terminate($this->process);
        proc_close($this->process);
        foreach (glob($this->directory . '/*') ?: [] as $file) {
            unlink($file);
        }
        rmdir($this->directory);
    }

    /**
     * The name that the server on the address gives itself, null when nothing listens there.
     */
    private function askForName(): ?string
    {
        $connection = @stream_socket_client('tcp://' . $this->address);
        if ($connection === false) {
            return null;
        }
        stream_set_timeout($connection, 5);
        fwrite($connection, "GET /name HTTP/1.0\r\nHost: " . $this->address . "\r\n\r\n");
        $response = explode("\r\n\r\n", (string) stream_get_contents($connection), 2);
        fclose($connection);

        return $response[1] ?? null;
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
        for ($attempt = 0; $attempt < 500 && proc_get_status($this->process)['running']; $attempt++) {
            $name = $this->askForName();
            if ($name === basename($this->directory)) {
                return;
            }
            // the free port was taken before this server could bind it, so the spans would go to another test
            if ($name !== null) {
                throw new RuntimeException('Another server listens on ' . $this->address);
            }
            usleep(10_000);
        }

        throw new RuntimeException(sprintf(
            "The OTLP receiver does not listen:\n%s",
            (string) @file_get_contents($this->directory . '/server.log'),
        ));
    }
}

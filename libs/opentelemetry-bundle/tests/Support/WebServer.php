<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use RuntimeException;

/**
 * A PHP built-in web server that runs one script for every request.
 */
class WebServer
{
    /** @var resource */
    private $process;
    private string $address;
    /** @var resource */
    private $errorFile;

    /**
     * @param array<string, string> $environment
     */
    public function __construct(string $router, array $environment)
    {
        $this->address = $this->findFreeAddress();
        $errorFile = tmpfile();
        if ($errorFile === false) {
            throw new RuntimeException('Cannot create a temporary file');
        }
        $this->errorFile = $errorFile;

        $process = proc_open(
            [PHP_BINARY, '-S', $this->address, $router],
            [1 => ['file', '/dev/null', 'w'], 2 => $errorFile],
            $pipes,
            null,
            $environment,
        );
        if ($process === false) {
            throw new RuntimeException('Cannot start the web server');
        }
        $this->process = $process;
        $this->waitUntilListening();
    }

    public function __destruct()
    {
        proc_terminate($this->process);
        proc_close($this->process);
    }

    public function url(): string
    {
        return 'http://' . $this->address;
    }

    /**
     * The access log of the server and everything the script logs.
     */
    public function errorOutput(): string
    {
        rewind($this->errorFile);

        return (string) stream_get_contents($this->errorFile);
    }

    private function findFreeAddress(): string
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
        throw new RuntimeException('The web server does not listen');
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use Keboola\OpenTelemetryBundle\Tests\Support\Service\Runtime;
use RuntimeException;

/**
 * A RoadRunner server that serves tests/Support/roadrunner/app.php, by default with one worker, so that all
 * requests share one process.
 */
class RoadRunner
{
    /** @var resource */
    private $process;
    /** @var resource */
    private $logFile;
    private string $address;
    private string $configFile;
    private ?int $exitCode = null;
    private bool $terminated = false;

    /**
     * @param array<string, string> $environment
     * @param array<string, mixed> $pool
     * @param 'app'|'canary'|'console' $worker the script of tests/Support/roadrunner that the workers run
     */
    public function __construct(array $environment, array $pool = ['num_workers' => 1], string $worker = 'app')
    {
        $this->address = $this->findFreeAddress();
        $this->configFile = sys_get_temp_dir() . '/rr-' . bin2hex(random_bytes(6)) . '.yaml';
        // JSON is YAML
        file_put_contents($this->configFile, json_encode([
            'version' => '3',
            'rpc' => ['listen' => 'tcp://' . $this->findFreeAddress()],
            'server' => [
                // the standard output of a worker carries the protocol of RoadRunner
                'command' => PHP_BINARY . ' -d display_errors=stderr ' . __DIR__ . '/roadrunner/' . $worker . '.php',
                'env' => [['APP_RUNTIME' => Runtime::class]],
            ],
            'logs' => ['level' => 'info', 'mode' => 'production'],
            'http' => ['address' => $this->address, 'pool' => $pool],
        ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));

        $logFile = tmpfile();
        if ($logFile === false) {
            throw new RuntimeException('Cannot create a temporary file');
        }
        $this->logFile = $logFile;
        $process = proc_open(
            ['rr', 'serve', '-c', $this->configFile],
            [1 => $logFile, 2 => $logFile],
            $pipes,
            null,
            ['PATH' => (string) getenv('PATH')] + $environment,
        );
        if ($process === false) {
            throw new RuntimeException('Cannot start RoadRunner');
        }
        $this->process = $process;
        $this->waitUntilListening();
    }

    public function __destruct()
    {
        $this->stop();
        proc_close($this->process);
        unlink($this->configFile);
    }

    /**
     * @param array<string, string> $headers
     * @return array{status: int, body: array<string, mixed>, seconds: float}
     */
    public function request(string $path, array $headers = []): array
    {
        $connection = $this->send($path, $headers);

        return $this->receive($connection);
    }

    /**
     * @param array<string, string> $headers
     * @return array{resource, int} the connection and the time the request was sent
     */
    public function send(string $path, array $headers = []): array
    {
        $start = (int) hrtime(true);
        $connection = stream_socket_client('tcp://' . $this->address);
        if ($connection === false) {
            throw new RuntimeException('Cannot connect to RoadRunner');
        }
        $request = sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n", $path, $this->address);
        foreach ($headers as $name => $value) {
            $request .= $name . ': ' . $value . "\r\n";
        }
        fwrite($connection, $request . "\r\n");

        return [$connection, $start];
    }

    /**
     * @param array{resource, int} $sent
     * @return array{status: int, body: array<string, mixed>, seconds: float}
     */
    public function receive(array $sent): array
    {
        [$connection, $start] = $sent;
        stream_set_timeout($connection, 30);
        $response = (string) stream_get_contents($connection);
        $seconds = ((int) hrtime(true) - $start) / 1_000_000_000;
        fclose($connection);

        if (preg_match('~^HTTP/1\.1 (\d{3})~', $response, $matches) !== 1) {
            throw new RuntimeException("No response from RoadRunner:\n" . $this->log());
        }
        $body = preg_match('~\{.*\}~s', $response, $json) === 1 ? json_decode($json[0], true) : null;

        /** @var array<string, mixed> $body */
        $body = is_array($body) ? $body : [];

        return ['status' => (int) $matches[1], 'body' => $body, 'seconds' => $seconds];
    }

    /**
     * Sends SIGTERM without waiting for the end of the server.
     */
    public function terminate(): void
    {
        $this->terminated = true;
        proc_terminate($this->process, SIGTERM);
    }

    /**
     * Stops the server as the end of a pod does, with SIGTERM, and returns its exit code.
     */
    public function stop(): int
    {
        if ($this->exitCode !== null) {
            return $this->exitCode;
        }

        // a second signal would make RoadRunner end without waiting for its workers
        if (!$this->terminated) {
            $this->terminate();
        }
        for ($attempt = 0; $attempt < 4000; $attempt++) {
            $status = proc_get_status($this->process);
            if (!$status['running']) {
                return $this->exitCode = $status['exitcode'];
            }
            usleep(10_000);
        }
        proc_terminate($this->process, SIGKILL);

        throw new RuntimeException("RoadRunner does not stop:\n" . $this->log());
    }

    /**
     * The log of the server and everything the workers wrote to their error output.
     */
    public function log(): string
    {
        rewind($this->logFile);

        return (string) stream_get_contents($this->logFile);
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
        for ($attempt = 0; $attempt < 1000; $attempt++) {
            $connection = @stream_socket_client('tcp://' . $this->address);
            if ($connection !== false) {
                fclose($connection);

                return;
            }
            if (!proc_get_status($this->process)['running']) {
                break;
            }
            usleep(10_000);
        }
        throw new RuntimeException("RoadRunner does not listen:\n" . $this->log());
    }
}

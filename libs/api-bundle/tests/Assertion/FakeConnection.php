<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use RuntimeException;

/**
 * A real HTTP server standing in for Connection (Manage and Storage API).
 */
final class FakeConnection
{
    private const DEFAULTS = [
        'projectId' => 42,
        'role' => 'admin',
        'detail' => [],
        'exchangeStatus' => 401,
        'exchangeCode' => 'some.code',
        'exchangeFailsAfter' => 1000,
        'exchangeDelay' => 0,
        'senderStatus' => 200,
        'senderScopes' => ['storage:assertion:act'],
        'verifyStatus' => 200,
        'retryAfter' => null,
        'redirectTo' => '',
        'authzStatus' => 200,
        'authzAnswer' => null,
        'authzDelayMs' => null,
    ];

    public readonly string $url;
    private readonly string $dir;
    /** @var resource */
    private $process;

    public function __construct()
    {
        $this->dir = sys_get_temp_dir() . '/' . uniqid('fake-connection-', true);
        mkdir($this->dir);

        $socket = stream_socket_server('tcp://127.0.0.1:0');
        assert($socket !== false);
        $address = (string) stream_socket_get_name($socket, false);
        fclose($socket);
        $this->url = 'http://' . $address;

        $this->setScenario([]);
        $process = proc_open(
            [PHP_BINARY, '-S', $address, __DIR__ . '/fake-connection.php'],
            [1 => ['file', '/dev/null', 'w'], 2 => ['file', '/dev/null', 'w']],
            $pipes,
            null,
            ['FAKE_CONNECTION_DIR' => $this->dir],
        );
        if ($process === false) {
            throw new RuntimeException('Cannot start the fake Connection.');
        }
        $this->process = $process;

        for ($i = 0; $i < 500; $i++) {
            $connection = @stream_socket_client('tcp://' . $address);
            if ($connection !== false) {
                fclose($connection);
                return;
            }
            usleep(10_000);
        }
        throw new RuntimeException('The fake Connection did not start.');
    }

    /**
     * @param array<string, mixed> $scenario
     */
    public function setScenario(array $scenario): void
    {
        file_put_contents($this->dir . '/scenario.json', json_encode($scenario + self::DEFAULTS));
        file_put_contents($this->dir . '/requests.jsonl', '');
    }

    /**
     * @return list<array{path: string, headers: array<string, string>, body: string}>
     */
    public function getRequests(): array
    {
        $requests = [];
        foreach (file($this->dir . '/requests.jsonl', FILE_IGNORE_NEW_LINES) ?: [] as $line) {
            /** @var array{path: string, headers: array<string, string>, body: string} $request */
            $request = json_decode($line, true);
            $requests[] = $request;
        }

        return $requests;
    }

    public function stop(): void
    {
        proc_terminate($this->process);
        proc_close($this->process);
        array_map('unlink', glob($this->dir . '/*') ?: []);
        rmdir($this->dir);
    }
}

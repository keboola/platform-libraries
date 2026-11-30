<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use RuntimeException;

/**
 * Accepts TCP connections and never answers: the operating system completes the handshake from the listen
 * backlog, and nothing reads from the socket.
 */
class StalledServer
{
    /** @var resource */
    private $socket;

    public function __construct()
    {
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        if ($socket === false) {
            throw new RuntimeException('Cannot open a listening socket');
        }
        $this->socket = $socket;
    }

    public function url(string $path = ''): string
    {
        return 'http://' . stream_socket_get_name($this->socket, false) . $path;
    }

    public function countConnections(): int
    {
        $connections = [];
        while (($connection = @stream_socket_accept($this->socket, 0)) !== false) {
            $connections[] = $connection;
        }

        return count($connections);
    }
}

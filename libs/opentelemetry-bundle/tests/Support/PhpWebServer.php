<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use RuntimeException;
use Symfony\Component\Filesystem\Filesystem;

/**
 * A web server that runs the scripts of tests/Support/web.
 */
abstract class PhpWebServer
{
    private const TIMEOUT_NANOS = 10 * 1_000_000_000;

    protected readonly string $directory;
    protected readonly string $address;
    /** @var array<string, resource> */
    private array $processes = [];

    protected function __construct()
    {
        $filesystem = new Filesystem();
        $this->directory = sys_get_temp_dir() . '/web-server-' . bin2hex(random_bytes(6));
        $filesystem->mkdir($this->directory . '/ini');
        // PHP can run as another user
        $filesystem->chmod($this->directory, 0777);
        $this->address = $this->findFreeAddress();
    }

    public function __destruct()
    {
        foreach ($this->processes as $process) {
            if (proc_get_status($process)['running']) {
                proc_terminate($process);
            }
            proc_close($process);
        }
        (new Filesystem())->remove($this->directory);
    }

    public function url(string $path = ''): string
    {
        return 'http://' . $this->address . $path;
    }

    public function address(): string
    {
        return $this->address;
    }

    /**
     * The file that the /slow request creates when it starts.
     */
    public function markerFile(): string
    {
        return $this->directory . '/started';
    }

    /**
     * Sends a signal to the main process of the server that runs PHP.
     */
    public function signalPhpServer(int $signal): void
    {
        proc_terminate($this->processes[$this->phpServer()], $signal);
    }

    /**
     * Everything the servers and PHP have logged.
     */
    public function log(): string
    {
        $log = '';
        foreach (glob($this->directory . '/{*.log,*.out}', GLOB_BRACE) ?: [] as $file) {
            $log .= file_get_contents($file);
        }

        return $log;
    }

    /**
     * The name that the process which runs PHP was started with.
     */
    abstract protected function phpServer(): string;

    /**
     * The environment of a server process: the given variables, and an ini file of the test beside those of the image.
     *
     * @param array<string, string> $environment
     * @param list<string> $iniSettings `name=value`
     * @return array<string, string>
     */
    protected function environment(array $environment, array $iniSettings): array
    {
        // errors go to the log and not into the response, as in production
        $iniSettings = ['display_errors=0', 'log_errors=1', ...$iniSettings];
        (new Filesystem())->dumpFile($this->directory . '/ini/test.ini', implode("\n", $iniSettings) . "\n");

        return [
            'PATH' => (string) getenv('PATH'),
            // an empty entry is the directory of the image
            'PHP_INI_SCAN_DIR' => ':' . $this->directory . '/ini',
            'TEST_MARKER' => $this->markerFile(),
        ] + $environment;
    }

    /**
     * @param list<string> $command
     * @param array<string, string> $environment
     */
    protected function start(string $name, array $command, array $environment, string $address): void
    {
        $output = ['file', $this->directory . '/' . $name . '.out', 'a'];
        // a process group of its own: on stop, Apache signals its whole group, the test runner included
        $process = proc_open(['setsid', ...$command], [1 => $output, 2 => $output], $pipes, null, $environment);
        if ($process === false) {
            throw new RuntimeException('Cannot start ' . $name);
        }
        $this->processes[$name] = $process;

        $deadline = hrtime(true) + self::TIMEOUT_NANOS;
        while (($connection = @stream_socket_client('tcp://' . $address)) === false) {
            if (!proc_get_status($process)['running'] || hrtime(true) > $deadline) {
                throw new RuntimeException(sprintf("%s does not listen:\n%s", $name, $this->log()));
            }
            usleep(10_000);
        }
        fclose($connection);
    }

    protected function findFreeAddress(): string
    {
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        if ($socket === false) {
            throw new RuntimeException('Cannot find a free port');
        }
        $address = (string) stream_socket_get_name($socket, false);
        fclose($socket);

        return $address;
    }
}

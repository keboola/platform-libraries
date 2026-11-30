<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use RuntimeException;

/**
 * A script of tests/Support/app in a running PHP process that signals can be sent to.
 */
class SignalledProcess
{
    private const TIMEOUT_NANOS = 10 * 1_000_000_000;

    /** @var resource */
    private $process;
    /** @var resource */
    private $pipe;
    /** @var resource */
    private $errorFile;
    private string $output = '';

    /**
     * @param array<string, string> $environment
     * @param list<string> $iniSettings `name=value`
     */
    public function __construct(string $script, array $environment, array $iniSettings = [])
    {
        $command = [PHP_BINARY];
        foreach ($iniSettings as $setting) {
            array_push($command, '-d', $setting);
        }
        array_push($command, __DIR__ . '/app/' . $script . '.php', dirname(__DIR__, 2) . '/vendor/autoload.php');

        $errorFile = tmpfile();
        if ($errorFile === false) {
            throw new RuntimeException('Cannot create a temporary file');
        }
        $this->errorFile = $errorFile;
        $process = proc_open(
            $command,
            [1 => ['pipe', 'w'], 2 => $errorFile],
            $pipes,
            null,
            ['PATH' => (string) getenv('PATH')] + $environment,
        );
        if ($process === false) {
            throw new RuntimeException('Cannot start PHP');
        }
        /** @var array{1: resource} $pipes */
        $this->process = $process;
        $this->pipe = $pipes[1];
        stream_set_blocking($this->pipe, false);
    }

    public function __destruct()
    {
        if (proc_get_status($this->process)['running']) {
            proc_terminate($this->process, 9);
        }
        proc_close($this->process);
    }

    public function waitForLine(string $line): void
    {
        $deadline = hrtime(true) + self::TIMEOUT_NANOS;
        while (!str_contains($this->output, $line . "\n")) {
            $running = proc_get_status($this->process)['running'];
            $this->output .= (string) stream_get_contents($this->pipe);
            if (str_contains($this->output, $line . "\n")) {
                return;
            }
            if (!$running || hrtime(true) > $deadline) {
                throw new RuntimeException(sprintf(
                    "The script did not print \"%s\":\n%s\n%s",
                    $line,
                    $this->output,
                    $this->errorOutput(),
                ));
            }
            usleep(10_000);
        }
    }

    public function signal(int $signal): void
    {
        proc_terminate($this->process, $signal);
    }

    /**
     * @return array{exitCode: ?int, killedBy: ?int, output: string}
     */
    public function wait(): array
    {
        $deadline = hrtime(true) + self::TIMEOUT_NANOS;
        // the exit code is reported once, by the first call after the process has ended
        while (($status = proc_get_status($this->process))['running']) {
            $this->output .= (string) stream_get_contents($this->pipe);
            if (hrtime(true) > $deadline) {
                throw new RuntimeException("The script does not end:\n" . $this->output);
            }
            usleep(10_000);
        }
        $this->output .= (string) stream_get_contents($this->pipe);

        return [
            'exitCode' => $status['signaled'] ? null : $status['exitcode'],
            'killedBy' => $status['signaled'] ? $status['termsig'] : null,
            'output' => $this->output,
        ];
    }

    public function errorOutput(): string
    {
        rewind($this->errorFile);

        return (string) stream_get_contents($this->errorFile);
    }
}

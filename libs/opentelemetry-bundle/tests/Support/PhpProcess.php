<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use RuntimeException;

/**
 * Runs a script of tests/Support/app in a new PHP process whose environment holds only what is given.
 */
class PhpProcess
{
    private function __construct(
        public readonly int $exitCode,
        public readonly string $output,
        public readonly string $errorOutput,
    ) {
    }

    /**
     * @param array<string, string> $environment
     * @param list<string> $iniSettings `name=value`
     * @param bool $withoutPhpIni no php.ini and so no shared extension
     */
    public static function run(
        string $script,
        array $environment = [],
        array $iniSettings = [],
        ?string $autoload = null,
        bool $withoutPhpIni = false,
    ): self {
        $command = $withoutPhpIni ? [PHP_BINARY, '-n'] : [PHP_BINARY];
        foreach ($iniSettings as $setting) {
            array_push($command, '-d', $setting);
        }
        $command[] = __DIR__ . '/app/' . $script . '.php';
        $command[] = $autoload ?? dirname(__DIR__, 2) . '/vendor/autoload.php';

        $errorFile = tmpfile();
        if ($errorFile === false) {
            throw new RuntimeException('Cannot create a temporary file');
        }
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
        $output = (string) stream_get_contents($pipes[1]);
        fclose($pipes[1]);
        $exitCode = proc_close($process);
        rewind($errorFile);

        return new self($exitCode, $output, (string) stream_get_contents($errorFile));
    }

    /**
     * @return array<string, mixed> the JSON object the script printed
     */
    public function result(): array
    {
        $result = json_decode($this->output, true);
        if (!is_array($result)) {
            throw new RuntimeException(sprintf(
                "The script printed no JSON (exit code %d):\n%s\n%s",
                $this->exitCode,
                $this->output,
                $this->errorOutput,
            ));
        }

        /** @var array<string, mixed> $result */
        return $result;
    }
}

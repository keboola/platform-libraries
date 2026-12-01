<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use Symfony\Component\Filesystem\Filesystem;

/**
 * A FrankenPHP server for the scripts of tests/Support/web, in classic mode: threads of one process run PHP, a new
 * script for every request. It needs the image of the library, which has FrankenPHP.
 */
class FrankenPhpServer extends PhpWebServer
{
    public const SAPI = 'frankenphp';

    /**
     * @param array<string, string> $environment
     * @param list<string> $iniSettings `name=value`
     * @param int $threads the PHP threads that serve requests
     * @param list<array{string, string}> $phpIni `php_ini` of the Caddyfile: name and value
     * @param string $script the script of tests/Support/web that gets the requests for paths that are no file
     * @param bool $compress compresses responses of any length, with `encode` as in the Caddyfile of the official image
     */
    public function __construct(
        array $environment,
        array $iniSettings = [],
        int $threads = 2,
        array $phpIni = [],
        string $script = 'app.php',
        bool $compress = false,
    ) {
        parent::__construct();
        [, $port] = explode(':', $this->address);
        (new Filesystem())->dumpFile($this->directory . '/Caddyfile', implode("\n", [
            '{',
            'admin off',
            'auto_https off',
            'frankenphp {',
            'num_threads ' . $threads,
            ...array_map(static fn(array $setting): string => sprintf('php_ini %s "%s"', ...$setting), $phpIni),
            '}',
            '}',
            ':' . $port . ' {',
            'bind 127.0.0.1',
            'root * "' . __DIR__ . '/web"',
            // also the short responses of the tests, which are below the default minimum length
            ...($compress ? ['encode zstd br gzip {', 'minimum_length 1', '}'] : []),
            'php_server {',
            'index ' . $script,
            '}',
            '}',
        ]) . "\n");
        $this->start(
            self::SAPI,
            ['frankenphp', 'run', '--config', $this->directory . '/Caddyfile', '--adapter', 'caddyfile'],
            [
                // as in the official image
                'GODEBUG' => 'cgocheck=0',
                'XDG_CONFIG_HOME' => $this->directory . '/config',
                'XDG_DATA_HOME' => $this->directory . '/data',
            ] + $this->environment($environment, $iniSettings),
            $this->address,
        );
    }

    protected function phpServer(): string
    {
        return self::SAPI;
    }
}

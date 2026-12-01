<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use RuntimeException;
use Symfony\Component\Filesystem\Filesystem;

/**
 * An Apache server for the scripts of tests/Support/web, with PHP in the server (mod_php) or in PHP-FPM behind it.
 * It needs the image of the library, which has Apache and PHP-FPM.
 */
class ApacheServer
{
    public const MOD_PHP = 'mod_php';
    public const FPM = 'fpm';

    private const MODULES = '/usr/lib/apache2/modules/';
    private const TIMEOUT_NANOS = 10 * 1_000_000_000;

    private string $directory;
    private string $address;
    /** @var array<string, resource> */
    private array $processes = [];

    /**
     * @param self::MOD_PHP|self::FPM $sapi
     * @param array<string, string> $environment
     * @param list<string> $iniSettings `name=value`
     * @param int $processes the PHP processes that serve requests
     * @param bool $newProcessPerRequest each request gets a PHP process that has served none
     * @param int $fpmStopSeconds `process_control_timeout` of PHP-FPM, which is 0 by default
     * @param list<array{'php_value'|'php_admin_value', string, string}> $phpSettings settings of the web server,
     *     of the Apache configuration or of the FPM pool: directive, name and value
     * @param string $script the script of tests/Support/web that gets the requests for paths that are no file
     */
    public function __construct(
        private readonly string $sapi,
        array $environment,
        array $iniSettings = [],
        int $processes = 2,
        bool $newProcessPerRequest = false,
        bool $fpmClearsEnvironment = false,
        int $fpmStopSeconds = 0,
        array $phpSettings = [],
        string $script = 'app.php',
    ) {
        $filesystem = new Filesystem();
        $this->directory = sys_get_temp_dir() . '/apache-' . bin2hex(random_bytes(6));
        $filesystem->mkdir($this->directory . '/ini');
        // PHP runs as another user
        $filesystem->chmod($this->directory, 0777);
        // errors go to the log and not into the response, as in production
        $iniSettings = ['display_errors=0', 'log_errors=1', ...$iniSettings];
        $filesystem->dumpFile($this->directory . '/ini/test.ini', implode("\n", $iniSettings) . "\n");
        $this->address = $this->findFreeAddress();

        $environment = [
            'PATH' => (string) getenv('PATH'),
            // an empty entry is the directory of the image
            'PHP_INI_SCAN_DIR' => ':' . $this->directory . '/ini',
            'TEST_MARKER' => $this->markerFile(),
        ] + $environment;

        if ($sapi === self::FPM) {
            $fpmAddress = $this->findFreeAddress();
            $filesystem->dumpFile($this->directory . '/fpm.conf', implode("\n", [
                '[global]',
                'error_log = ' . $this->directory . '/fpm.log',
                'process_control_timeout = ' . $fpmStopSeconds,
                '[www]',
                'user = www-data',
                'group = www-data',
                'listen = ' . $fpmAddress,
                'pm = static',
                'pm.max_children = ' . $processes,
                'pm.max_requests = ' . ($newProcessPerRequest ? 1 : 0),
                'clear_env = ' . ($fpmClearsEnvironment ? 'yes' : 'no'),
                'catch_workers_output = yes',
                'decorate_workers_output = no',
                ...array_map(
                    static fn(array $setting): string => sprintf('%s[%s] = %s', ...$setting),
                    $phpSettings,
                ),
            ]) . "\n");
            $this->start(
                self::FPM,
                ['php-fpm', '--nodaemonize', '--fpm-config', $this->directory . '/fpm.conf'],
                $environment,
                $fpmAddress,
            );
            $handler = [
                'LoadModule proxy_module ' . self::MODULES . 'mod_proxy.so',
                'LoadModule proxy_fcgi_module ' . self::MODULES . 'mod_proxy_fcgi.so',
                '<FilesMatch "\.php$">',
                'SetHandler "proxy:fcgi://' . $fpmAddress . '"',
                '</FilesMatch>',
            ];
        } else {
            $handler = [
                'LoadModule php_module ' . self::MODULES . 'libphp.so',
                'StartServers ' . $processes,
                'MinSpareServers ' . $processes,
                'MaxSpareServers ' . $processes,
                'ServerLimit ' . $processes,
                'MaxRequestWorkers ' . $processes,
                'MaxConnectionsPerChild ' . ($newProcessPerRequest ? 1 : 0),
                '<FilesMatch "\.php$">',
                'SetHandler application/x-httpd-php',
                '</FilesMatch>',
                ...array_map(
                    static fn(array $setting): string => implode(' ', $setting),
                    $phpSettings,
                ),
            ];
        }

        $documentRoot = __DIR__ . '/web';
        $filesystem->dumpFile($this->directory . '/apache.conf', implode("\n", [
            'ServerRoot "' . $this->directory . '"',
            'ServerName localhost',
            'PidFile "' . $this->directory . '/apache.pid"',
            'ErrorLog "' . $this->directory . '/apache.log"',
            'Listen ' . $this->address,
            'User www-data',
            'Group www-data',
            'LoadModule mpm_prefork_module ' . self::MODULES . 'mod_mpm_prefork.so',
            'LoadModule authz_core_module ' . self::MODULES . 'mod_authz_core.so',
            'LoadModule dir_module ' . self::MODULES . 'mod_dir.so',
            ...$handler,
            'DocumentRoot "' . $documentRoot . '"',
            '<Directory "' . $documentRoot . '">',
            'Require all granted',
            'FallbackResource /' . $script,
            '</Directory>',
        ]) . "\n");
        $this->start(
            self::MOD_PHP,
            ['apache2', '-f', $this->directory . '/apache.conf', '-DFOREGROUND'],
            $environment,
            $this->address,
        );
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
        proc_terminate($this->processes[$this->sapi], $signal);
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
     * @param list<string> $command
     * @param array<string, string> $environment
     */
    private function start(string $name, array $command, array $environment, string $address): void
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
}

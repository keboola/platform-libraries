<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\ExportApp;

use Monolog\Formatter\JsonFormatter;
use Monolog\Formatter\LineFormatter;
use Psr\Container\ContainerInterface;
use Psr\Log\LoggerInterface;
use RuntimeException;
use Symfony\Bundle\FrameworkBundle\Kernel\MicroKernelTrait;
use Symfony\Component\Console\Event\ConsoleEvent;
use Symfony\Component\DependencyInjection\Loader\Configurator\ContainerConfigurator;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Kernel;
use Symfony\Component\Routing\Loader\Configurator\RoutingConfigurator;

/**
 * The application of a service, in the directory that the process runs in. TEST_APP_LOGS says where it logs.
 */
class ExportKernel extends Kernel
{
    use MicroKernelTrait;

    public function __construct(string $environment, bool $debug)
    {
        parent::__construct(getenv('TEST_APP_ENVIRONMENT') ?: $environment, $debug);
    }

    public function getProjectDir(): string
    {
        return (string) getcwd();
    }

    public function boot(): void
    {
        if (getenv('TEST_APP_NEEDS_BOOTSTRAP') === 'on' && !defined('EXPORT_APP_BOOTSTRAPPED')) {
            throw new RuntimeException('the bootstrap file of the app did not run');
        }
        parent::boot();
    }

    public function health(): Response
    {
        return new Response('ok');
    }

    public function terminate(Request $request, Response $response): void
    {
        if (getenv('TEST_APP_TERMINATE') !== 'off') {
            parent::terminate($request, $response);
        }
    }

    public function broken(): Response
    {
        throw new RuntimeException('the database of the app is gone');
    }

    public function logBeforeAndAfterACommand(ConsoleEvent $event): void
    {
        /** @var ContainerInterface $services */
        $services = $this->getContainer()->get('test.service_container');
        /** @var LoggerInterface $logger */
        $logger = $services->get('logger');
        $logger->error('a line of the application');
    }

    protected function configureContainer(ContainerConfigurator $container): void
    {
        if (getenv('TEST_APP_CONSOLE_LOGS') === 'on') {
            $kernel = $container->services()->set('kernel', self::class)->synthetic()->public();
            foreach (['console.command', 'console.terminate'] as $event) {
                $kernel->tag('kernel.event_listener', ['event' => $event, 'method' => 'logBeforeAndAfterACommand']);
            }
        }

        $container->parameters()->set('app_name', 'export-app');
        $container->extension('framework', [
            'secret' => 'secret',
            'test' => getenv('TEST_APP_FRAMEWORK_TEST') !== 'off',
            'http_method_override' => false,
        ]);

        $handler = ['type' => 'stream', 'path' => 'php://stderr', 'level' => 'debug', 'channels' => ['!event']];
        switch (getenv('TEST_APP_LOGS') ?: 'json') {
            case 'json':
                $handler['formatter'] = 'monolog.formatter.json';
                $container->services()->set('monolog.formatter.json', JsonFormatter::class);
                break;
            case 'line':
                $handler['path'] = 'php://stdout';
                break;
            case 'file':
                $handler['path'] = '%kernel.logs_dir%/test.log';
                break;
            case 'without extra':
                $handler['formatter'] = 'app.bare_formatter';
                $container->services()->set('app.bare_formatter', LineFormatter::class)->args(["%%message%%\n"]);
                break;
        }
        $container->extension('monolog', ['handlers' => ['main' => $handler]]);
    }

    protected function configureRoutes(RoutingConfigurator $routes): void
    {
        $routes->add('health', '/health-check')->controller('kernel::health');
        $routes->add('broken', '/broken')->controller('kernel::broken');
    }
}

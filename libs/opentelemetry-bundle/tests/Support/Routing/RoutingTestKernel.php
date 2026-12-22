<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Routing;

use Keboola\OpenTelemetryBundle\KeboolaOpenTelemetryBundle;
use Psr\Log\NullLogger;
use Symfony\Bundle\FrameworkBundle\FrameworkBundle;
use Symfony\Bundle\FrameworkBundle\Kernel\MicroKernelTrait;
use Symfony\Component\DependencyInjection\Loader\Configurator\ContainerConfigurator;
use Symfony\Component\HttpKernel\Kernel;
use Symfony\Component\Routing\Loader\Configurator\RoutingConfigurator;

use function Symfony\Component\DependencyInjection\Loader\Configurator\service;

/**
 * An application with a router, as a service has it.
 */
class RoutingTestKernel extends Kernel
{
    use MicroKernelTrait;

    public function __construct(private readonly string $workDir, bool $debug = true)
    {
        parent::__construct('test', $debug);
    }

    public function registerBundles(): iterable
    {
        yield new FrameworkBundle();
        yield new KeboolaOpenTelemetryBundle();
    }

    public function getProjectDir(): string
    {
        return $this->workDir;
    }

    public function getCacheDir(): string
    {
        return $this->workDir . '/cache';
    }

    public function getLogDir(): string
    {
        return $this->workDir . '/log';
    }

    // the compiled container depends on the work directory, and PHP cannot redeclare its class for another one
    protected function getContainerClass(): string
    {
        return 'RoutingTestKernelContainer' . md5($this->workDir);
    }

    protected function configureContainer(ContainerConfigurator $container): void
    {
        $container->extension('framework', [
            'secret' => 'secret',
            'http_method_override' => false,
            'property_info' => false,
            // Symfony 6.4 reports both as deprecated when they are not set
            'handle_all_throwables' => true,
            'php_errors' => ['log' => true],
        ]);
        $container->extension('keboola_open_telemetry', ['app_name' => 'my-app']);
        $container->parameters()->set('api_prefix', 'api');
        $container->services()->set('logger', NullLogger::class);
        $container->services()->set(RoutingTestController::class)
            ->args([service('http_kernel')])
            ->tag('controller.service_arguments');
    }

    protected function configureRoutes(RoutingConfigurator $routes): void
    {
        $show = RoutingTestController::class . '::show';
        $routes->add('app_show', '/apps/{appId}')->controller($show)->methods(['GET']);
        $routes->add('repository', '/repos/{name}/')->controller($show);
        $routes->add('item', '/items/{id<\d+>}')->controller($show);
        $routes->add('blog', '/blog/{page?1}')->controller($show);
        $routes->add('pages', '/pages/{!page?1}')->controller($show);
        $routes->add('prefixed', '/%api_prefix%/things')->controller($show);
        $routes->add('article', ['en' => '/en/article/{id}', 'cs' => '/cs/clanek/{id}'])->controller($show);
        // Symfony takes a list of paths as localized routes with the locales 0 and 1
        $routes->add('files', ['/files/{id}', '/documents/{id}'])->controller($show);
        $routes->add('help', '/{_locale}/help')->controller($show);
        $routes->import(AttributeRoutesController::class, 'attribute');
        // a route of its own whose name looks like the one of a locale of `news`
        $routes->add('news', '/{_locale}/news')->controller($show);
        $routes->add('news.en', '/english-news')->controller($show);
        $routes->add('failure', '/failures/{id}')->controller(RoutingTestController::class . '::fail');
        $routes->add('parent', '/parents/{id}')->controller(RoutingTestController::class . '::forward');
    }
}

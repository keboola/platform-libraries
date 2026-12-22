<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\API\Trace\SpanInterface;
use Symfony\Component\Config\ConfigCache;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\HttpKernel\CacheWarmer\CacheWarmerInterface;
use Symfony\Component\HttpKernel\Event\TerminateEvent;
use Symfony\Component\HttpKernel\KernelEvents;
use Symfony\Component\Routing\RouterInterface;
use Throwable;

/**
 * Replaces the name of the route in `_route` with its path, so that auto-symfony names the server span and sets
 * `http.route` with the path (record 0006).
 *
 * @internal
 */
class RoutePathListener implements EventSubscriberInterface, CacheWarmerInterface
{
    use LogsMessagesTrait;

    private const FILE = 'keboola_open_telemetry_route_paths.php';

    public function __construct(
        private readonly ?RouterInterface $router,
        private readonly string $buildDir,
        private readonly bool $debug,
    ) {
    }

    public static function getSubscribedEvents(): array
    {
        // last: every other listener sees the name of the route, and auto-symfony reads `_route` right after them
        return [KernelEvents::TERMINATE => ['onTerminate', PHP_INT_MIN]];
    }

    public function onTerminate(TerminateEvent $event): void
    {
        $attributes = $event->getRequest()->attributes;
        // auto-symfony keeps the server span here
        $span = $attributes->get(SpanInterface::class);
        $route = $attributes->get('_route');
        if (!$span instanceof SpanInterface || !$span->isRecording() || !is_string($route)) {
            return;
        }

        try {
            $paths = $this->paths();
        } catch (Throwable $e) {
            self::logWarning('The paths of the routes cannot be read', ['exception' => $e]);
            return;
        }
        // Symfony stores a localized route as "<name>.<locale>"
        $locale = $attributes->get('_locale');
        $path = $paths[$route] ?? (is_scalar($locale) ? $paths[$route . '.' . $locale] ?? null : null);
        if ($path !== null) {
            $attributes->set('_route', $path);
        }
    }

    public function isOptional(): bool
    {
        return false;
    }

    /**
     * @return list<string>
     */
    public function warmUp(string $cacheDir, ?string $buildDir = null): array
    {
        $this->paths();

        return [];
    }

    /**
     * Loading the routes costs milliseconds, so the paths are kept in a file that opcache holds.
     *
     * @return array<string, string> the path of each route by its name
     */
    private function paths(): array
    {
        if ($this->router === null) {
            return [];
        }

        $cache = new ConfigCache($this->buildDir . '/' . self::FILE, $this->debug);
        if (!$cache->isFresh()) {
            $routes = $this->router->getRouteCollection();
            $paths = [];
            foreach ($routes as $name => $route) {
                $paths[$name] = $route->getPath();
            }
            $cache->write('<?php return ' . var_export($paths, true) . ';', $routes->getResources());
        }

        /** @var array<string, string> */
        return require $cache->getPath();
    }
}

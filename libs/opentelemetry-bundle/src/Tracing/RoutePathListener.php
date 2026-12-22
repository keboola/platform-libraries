<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use Closure;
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
 * `http.route` with the path (record 0052).
 *
 * @internal
 */
class RoutePathListener implements EventSubscriberInterface, CacheWarmerInterface
{
    use LogsMessagesTrait;

    private const FILE = 'keboola_open_telemetry_route_paths.php';

    /** @var array<array<string>>|null the paths by the name of the route and by locale, '' for a route without one */
    private ?array $paths = null;

    /**
     * @param Closure(): ?object $router gives the router of the application, or null where it has none. A closure, so
     *     that a router that cannot be built fails where the failure is caught
     */
    public function __construct(
        private readonly Closure $router,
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
            // null, and read again for the next request, until the file exists
            $this->paths ??= $this->read();
        } catch (Throwable $e) {
            self::logWarning('The paths of the routes cannot be read', ['exception' => $e]);
            return;
        }
        $locale = $attributes->get('_locale');
        $paths = $this->paths[$route] ?? [];
        // '' also for a `_locale` that the route has no path of its own for
        $path = $paths[is_scalar($locale) ? (string) $locale : ''] ?? $paths[''] ?? null;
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
        // the warmer is not optional, so it runs at the first boot of any command: it must not stop one
        try {
            $this->write($this->cache());
        } catch (Throwable $e) {
            self::logWarning('The paths of the routes cannot be written', ['exception' => $e]);
        }

        return [];
    }

    /**
     * Loading the routes costs milliseconds, so outside debug no request does it: without the file of the warmer
     * there are no paths.
     *
     * @return array<array<string>>|null
     */
    private function read(): ?array
    {
        $cache = $this->cache();
        if ($this->debug && !$cache->isFresh()) {
            $this->write($cache);
        }
        if (!is_file($cache->getPath())) {
            return null;
        }

        /** @var array<array<string>> */
        return require $cache->getPath();
    }

    private function cache(): ConfigCache
    {
        return new ConfigCache($this->buildDir . '/' . self::FILE, $this->debug);
    }

    private function write(ConfigCache $cache): void
    {
        $router = ($this->router)();
        if (!$router instanceof RouterInterface) {
            return;
        }
        $routes = $router->getRouteCollection();
        $paths = [];
        foreach ($routes as $name => $route) {
            // without the mark of an important placeholder, `{!page}`
            $path = str_replace('{!', '{', $route->getPath());
            // a localized route and a list of paths are routes "<name>.<locale>" that keep <name> here
            $canonical = $route->getDefault('_canonical_route');
            $locale = $route->getDefault('_locale');
            if (is_string($canonical) && is_scalar($locale)) {
                $paths[$canonical][(string) $locale] = $path;
            } else {
                $paths[$name][''] = $path;
            }
        }
        $cache->write('<?php return ' . var_export($paths, true) . ';', $routes->getResources());
    }
}

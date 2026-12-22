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
 * `http.route` with the path (record 0052).
 *
 * @internal
 */
class RoutePathListener implements EventSubscriberInterface, CacheWarmerInterface
{
    use LogsMessagesTrait;

    private const FILE = 'keboola_open_telemetry_route_paths.php';

    /** @var array<string, string>|null the path of each route by its name */
    private ?array $paths = null;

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
            // null, and read again for the next request, until the file exists
            $this->paths ??= $this->read();
        } catch (Throwable $e) {
            self::logWarning('The paths of the routes cannot be read', ['exception' => $e]);
            return;
        }
        // Symfony stores a localized route as "<name>.<locale>". It goes first: a list of paths in an attribute also
        // has a route "<name>", which holds the first path only
        $locale = $attributes->get('_locale');
        $localized = is_scalar($locale) ? $this->paths[$route . '.' . $locale] ?? null : null;
        $path = $localized ?? $this->paths[$route] ?? null;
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
            if ($this->router !== null) {
                $this->write($this->router, $this->cache());
            }
        } catch (Throwable $e) {
            self::logWarning('The paths of the routes cannot be written', ['exception' => $e]);
        }

        return [];
    }

    /**
     * Loading the routes costs milliseconds, so outside debug no request does it: without the file of the warmer
     * there are no paths.
     *
     * @return array<string, string>|null
     */
    private function read(): ?array
    {
        $cache = $this->cache();
        if ($this->debug && $this->router !== null && !$cache->isFresh()) {
            $this->write($this->router, $cache);
        }
        if (!is_file($cache->getPath())) {
            return null;
        }

        /** @var array<string, string> */
        return require $cache->getPath();
    }

    private function cache(): ConfigCache
    {
        return new ConfigCache($this->buildDir . '/' . self::FILE, $this->debug);
    }

    private function write(RouterInterface $router, ConfigCache $cache): void
    {
        $routes = $router->getRouteCollection();
        $paths = [];
        foreach ($routes as $name => $route) {
            // without the mark of an important placeholder, `{!page}`
            $paths[$name] = str_replace('{!', '{', $route->getPath());
        }
        $cache->write('<?php return ' . var_export($paths, true) . ';', $routes->getResources());
    }
}

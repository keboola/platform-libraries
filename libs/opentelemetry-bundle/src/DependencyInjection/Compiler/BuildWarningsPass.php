<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection\Compiler;

use Closure;
use Composer\InstalledVersions;
use Http\Discovery\Psr17FactoryDiscovery;
use Keboola\OpenTelemetryBundle\Tracing\WithSpanHooks;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\API\Instrumentation\WithSpan;
use OpenTelemetry\SDK\Common\Http\Psr\Client\Discovery;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Throwable;

/**
 * Warns about a setup that works, but costs more or traces less than it should.
 *
 * @internal
 */
class BuildWarningsPass implements CompilerPassInterface
{
    use LogsMessagesTrait;

    /** @var Closure(string): bool */
    private readonly Closure $isExtensionLoaded;
    /** @var Closure(string): bool */
    private readonly Closure $isPackageInstalled;
    /** @var Closure(): bool */
    private readonly Closure $areAttributeHooksTurnedOff;
    /** @var Closure(): bool */
    private readonly Closure $areHttpFactoriesFound;
    /** @var Closure(): bool */
    private readonly Closure $isHttpClientFound;

    /**
     * @param (Closure(string): bool)|null $isExtensionLoaded
     * @param (Closure(string): bool)|null $isPackageInstalled
     * @param (Closure(): bool)|null $areAttributeHooksTurnedOff
     * @param (Closure(): bool)|null $areHttpFactoriesFound
     * @param (Closure(): bool)|null $isHttpClientFound
     */
    public function __construct(
        ?Closure $isExtensionLoaded = null,
        ?Closure $isPackageInstalled = null,
        ?Closure $areAttributeHooksTurnedOff = null,
        ?Closure $areHttpFactoriesFound = null,
        ?Closure $isHttpClientFound = null,
    ) {
        $this->isExtensionLoaded = $isExtensionLoaded ?? extension_loaded(...);
        $this->isPackageInstalled = $isPackageInstalled
            ?? static fn(string $package): bool => InstalledVersions::isInstalled($package);
        $this->areAttributeHooksTurnedOff = $areAttributeHooksTurnedOff ?? WithSpanHooks::isTurnedOffByPhpIni(...);
        $this->areHttpFactoriesFound = $areHttpFactoriesFound ?? self::findHttpFactories(...);
        $this->isHttpClientFound = $isHttpClientFound ?? self::findHttpClient(...);
    }

    public function process(ContainerBuilder $container): void
    {
        // record 0024
        if (!($this->isExtensionLoaded)('protobuf')) {
            self::logWarning('The PHP extension protobuf is not loaded, the export of spans costs much more CPU');
        }

        if (($this->isPackageInstalled)('guzzlehttp/guzzle')
            && !($this->isPackageInstalled)('open-telemetry/opentelemetry-auto-guzzle')
        ) {
            self::logWarning(
                'guzzlehttp/guzzle is installed without open-telemetry/opentelemetry-auto-guzzle: '
                    . 'Guzzle calls get no span and send no trace headers',
            );
        }

        if (!($this->areHttpFactoriesFound)()) {
            self::logWarning(
                'No PSR-17 HTTP factories are installed, such as nyholm/psr7 or guzzlehttp/psr7: '
                    . 'the SDK cannot start and no span is exported',
            );
        }
        if (!($this->isHttpClientFound)()) {
            self::logWarning(
                'No PSR-18 HTTP client is installed, such as guzzlehttp/guzzle or symfony/http-client: '
                    . 'the SDK cannot start and no span is exported',
            );
        }

        // record 0011
        if (($this->areAttributeHooksTurnedOff)()) {
            $marked = $this->findServiceMethodWithSpan($container);
            if ($marked !== null) {
                self::logWarning(sprintf(
                    'php.ini turns %s off: #[WithSpan] makes no spans, for example on %s',
                    WithSpanHooks::ENABLED,
                    $marked,
                ));
            }
        }
    }

    /**
     * What the transport of the SDK looks for, in the way it looks for it.
     */
    private static function findHttpFactories(): bool
    {
        try {
            Psr17FactoryDiscovery::findRequestFactory();
            Psr17FactoryDiscovery::findStreamFactory();
            Psr17FactoryDiscovery::findUriFactory();
        } catch (Throwable) {
            return false;
        }

        return true;
    }

    private static function findHttpClient(): bool
    {
        try {
            Discovery::find();
        } catch (Throwable) {
            return false;
        }

        return true;
    }

    /**
     * The first method with #[WithSpan] in the class of a service, null without one.
     */
    private function findServiceMethodWithSpan(ContainerBuilder $container): ?string
    {
        foreach ($container->getDefinitions() as $definition) {
            $class = $definition->getClass();
            if ($definition->isAbstract() || $class === null) {
                continue;
            }

            try {
                $class = $container->getParameterBag()->resolveValue($class);
                $reflection = is_string($class) ? $container->getReflectionClass($class, false) : null;
                if ($reflection === null) {
                    continue;
                }
                foreach ([$reflection, ...array_values($reflection->getInterfaces())] as $declaring) {
                    foreach ($declaring->getMethods() as $method) {
                        if ($method->getAttributes(WithSpan::class) !== []) {
                            return $reflection->getName() . '::' . $method->getName();
                        }
                    }
                }
            } catch (Throwable) {
                // a class that cannot be read is for another check of the container to report
            }
        }

        return null;
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection\Compiler;

use Closure;
use Composer\InstalledVersions;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;

/**
 * Warns about a setup that works, but costs more or traces less than it should.
 */
class BuildWarningsPass implements CompilerPassInterface
{
    use LogsMessagesTrait;

    /** @var Closure(string): bool */
    private readonly Closure $isExtensionLoaded;
    /** @var Closure(string): bool */
    private readonly Closure $isPackageInstalled;

    /**
     * @param (Closure(string): bool)|null $isExtensionLoaded
     * @param (Closure(string): bool)|null $isPackageInstalled
     */
    public function __construct(?Closure $isExtensionLoaded = null, ?Closure $isPackageInstalled = null)
    {
        $this->isExtensionLoaded = $isExtensionLoaded ?? extension_loaded(...);
        $this->isPackageInstalled = $isPackageInstalled
            ?? static fn(string $package): bool => InstalledVersions::isInstalled($package);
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
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\DependencyInjection\Compiler;

use Closure;
use Keboola\OpenTelemetryBundle\DependencyInjection\KeboolaOpenTelemetryExtension;
use Keboola\OpenTelemetryBundle\Tracing\WithSpanHooks;
use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\API\Instrumentation\WithSpan;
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
    /** @var Closure(): bool */
    private readonly Closure $areAttributeHooksTurnedOff;

    /**
     * @param (Closure(string): bool)|null $isExtensionLoaded
     * @param (Closure(): bool)|null $areAttributeHooksTurnedOff
     */
    public function __construct(
        ?Closure $isExtensionLoaded = null,
        ?Closure $areAttributeHooksTurnedOff = null,
    ) {
        $this->isExtensionLoaded = $isExtensionLoaded ?? extension_loaded(...);
        $this->areAttributeHooksTurnedOff = $areAttributeHooksTurnedOff ?? WithSpanHooks::isTurnedOffByPhpIni(...);
    }

    public function process(ContainerBuilder $container): void
    {
        // records 0024 and 0037
        if ($this->warnsAboutProtobuf($container) && !($this->isExtensionLoaded)('protobuf')) {
            self::logWarning('The PHP extension protobuf is not loaded, the export of spans costs much more CPU');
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

    private function warnsAboutProtobuf(ContainerBuilder $container): bool
    {
        $parameter = KeboolaOpenTelemetryExtension::MISSING_PROTOBUF_WARNING_PARAMETER;

        return !$container->hasParameter($parameter) || $container->getParameter($parameter) !== false;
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

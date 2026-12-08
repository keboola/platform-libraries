<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

use Keboola\OpenTelemetryBundle\Sdk\Suppression\RootClientSuppressionLoader;
use OpenTelemetry\SDK\Common\Configuration\Resolver\ResolverInterface;

/**
 * The settings the package changes (record 0028).
 *
 * Added behind the resolvers of the SDK, so a value is used only while neither the environment nor php.ini
 * has one, at the time the setting is read. Nothing is written to the environment.
 *
 * @internal
 */
class PackageDefaults implements ResolverInterface
{
    private const DEFAULTS = [
        'OTEL_PROPAGATORS' => 'tracecontext',
        'OTEL_TRACES_SAMPLER' => 'always_on',
        // export once, at the end of a unit of work (record 0012)
        'OTEL_BSP_SCHEDULE_DELAY' => '600000',
        'OTEL_BSP_MAX_QUEUE_SIZE' => '2048',
        'OTEL_BSP_MAX_EXPORT_BATCH_SIZE' => '2048',
        'OTEL_METRICS_EXPORTER' => 'none',
        'OTEL_LOGS_EXPORTER' => 'none',
        'OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS' => 'true',
    ];

    private const SUPPRESSION_STRATEGY = 'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY';

    /**
     * @param string $suppressionStrategy `spankind` when the strategy of the package cannot be registered: a name
     *     without its loader makes the SDK build tracers that do nothing
     */
    public function __construct(private readonly string $suppressionStrategy = RootClientSuppressionLoader::NAME)
    {
    }

    public function hasVariable(string $variableName): bool
    {
        return $variableName === self::SUPPRESSION_STRATEGY || isset(self::DEFAULTS[$variableName]);
    }

    public function retrieveValue(string $variableName): mixed
    {
        return $variableName === self::SUPPRESSION_STRATEGY
            ? $this->suppressionStrategy
            : (self::DEFAULTS[$variableName] ?? null);
    }
}

<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk;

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
        'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY' => 'spankind',
        // export once, at the end of a unit of work (record 0012)
        'OTEL_BSP_SCHEDULE_DELAY' => '600000',
        'OTEL_BSP_MAX_QUEUE_SIZE' => '2048',
        'OTEL_BSP_MAX_EXPORT_BATCH_SIZE' => '2048',
        'OTEL_METRICS_EXPORTER' => 'none',
        'OTEL_LOGS_EXPORTER' => 'none',
        'OTEL_PHP_INSTRUMENTATION_PDO_DISTRIBUTE_STATEMENT_TO_LINKED_SPANS' => 'true',
    ];

    public function hasVariable(string $variableName): bool
    {
        return isset(self::DEFAULTS[$variableName]);
    }

    public function retrieveValue(string $variableName): mixed
    {
        return self::DEFAULTS[$variableName] ?? null;
    }
}

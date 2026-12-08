<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\API\Configuration\ConfigEnv\EnvComponentLoader;
use OpenTelemetry\API\Configuration\ConfigEnv\EnvComponentLoaderRegistry;
use OpenTelemetry\API\Configuration\ConfigEnv\EnvResolver;
use OpenTelemetry\API\Configuration\Context as ConfigContext;
use OpenTelemetry\SDK\Trace\SpanSuppression\SpanKindSuppressionStrategy\SpanKindSuppressionStrategy;
use OpenTelemetry\SDK\Trace\SpanSuppression\SpanSuppressionStrategy;

/**
 * The value `kbc_spankind` of `OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY`: the strategy `spankind` of the SDK, and no
 * client span without a parent (record 0043).
 *
 * @implements EnvComponentLoader<SpanSuppressionStrategy>
 * @internal
 */
final class RootClientSuppressionLoader implements EnvComponentLoader
{
    public const NAME = 'kbc_spankind';

    public function load(
        EnvResolver $env,
        EnvComponentLoaderRegistry $registry,
        ConfigContext $context,
    ): SpanSuppressionStrategy {
        return new RootClientSuppressionStrategy(new SpanKindSuppressionStrategy());
    }

    public function name(): string
    {
        return self::NAME;
    }
}

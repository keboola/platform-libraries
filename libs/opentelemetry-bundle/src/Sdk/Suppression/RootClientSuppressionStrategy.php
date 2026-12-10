<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\SDK\Trace\SpanSuppression\SpanSuppressionStrategy;
use OpenTelemetry\SDK\Trace\SpanSuppression\SpanSuppressor;

/**
 * @internal
 */
final class RootClientSuppressionStrategy implements SpanSuppressionStrategy
{
    public function __construct(
        private readonly SpanSuppressionStrategy $inner,
        private readonly ?SpanLimit $limit = null,
    ) {
    }

    public function getSuppressor(string $name, ?string $version, ?string $schemaUrl): SpanSuppressor
    {
        return new RootClientSuppressor($this->inner->getSuppressor($name, $version, $schemaUrl), $this->limit);
    }
}

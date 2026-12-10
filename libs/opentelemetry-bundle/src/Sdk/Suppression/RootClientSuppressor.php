<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\SDK\Trace\SpanSuppression\SpanSuppression;
use OpenTelemetry\SDK\Trace\SpanSuppression\SpanSuppressor;

/**
 * @internal
 */
final class RootClientSuppressor implements SpanSuppressor
{
    public function __construct(private readonly SpanSuppressor $inner, private readonly ?SpanLimit $limit = null)
    {
    }

    /**
     * @param array<non-empty-string, mixed> $attributes
     */
    public function resolveSuppression(int $spanKind, array $attributes): SpanSuppression
    {
        $suppression = new ExcludedRequestSuppression($this->inner->resolveSuppression($spanKind, $attributes));
        if ($spanKind === SpanKind::KIND_CLIENT) {
            $suppression = new RootClientSuppression($suppression);
        }

        return $this->limit === null ? $suppression : new SpanLimitSuppression($suppression, $this->limit);
    }
}

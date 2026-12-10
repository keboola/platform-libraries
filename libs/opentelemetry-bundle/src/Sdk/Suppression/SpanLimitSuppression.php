<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\Context\ContextInterface;
use OpenTelemetry\SDK\Trace\SpanSuppression\SpanSuppression;

/**
 * Suppresses a span that the inner rule suppresses, or that is over the span limit (record 0049).
 *
 * @internal
 */
final class SpanLimitSuppression implements SpanSuppression
{
    public function __construct(private readonly SpanSuppression $inner, private readonly SpanLimit $limit)
    {
    }

    public function isSuppressed(ContextInterface $context): bool
    {
        return $this->inner->isSuppressed($context) || $this->limit->isOverLimit($context);
    }

    public function suppress(ContextInterface $context): ContextInterface
    {
        return $this->inner->suppress($context);
    }
}

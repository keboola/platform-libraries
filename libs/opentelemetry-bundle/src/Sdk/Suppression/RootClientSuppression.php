<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\Context\ContextInterface;
use OpenTelemetry\SDK\Trace\SpanSuppression\SpanSuppression;

/**
 * Suppresses a client span that the inner rule suppresses, or that has no parent (record 0043).
 *
 * @internal
 */
final class RootClientSuppression implements SpanSuppression
{
    public function __construct(private readonly SpanSuppression $inner)
    {
    }

    public function isSuppressed(ContextInterface $context): bool
    {
        return $this->inner->isSuppressed($context) || !Span::fromContext($context)->getContext()->isValid();
    }

    public function suppress(ContextInterface $context): ContextInterface
    {
        return $this->inner->suppress($context);
    }
}

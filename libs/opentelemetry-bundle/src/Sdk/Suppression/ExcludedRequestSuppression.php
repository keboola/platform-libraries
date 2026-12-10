<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\Context\ContextInterface;
use OpenTelemetry\SDK\Trace\SpanSuppression\SpanSuppression;

/**
 * Suppresses every span while the request that the kernel serves matches OTEL_PHP_EXCLUDED_URLS (record 0050).
 *
 * @internal
 */
final class ExcludedRequestSuppression implements SpanSuppression
{
    public function __construct(private readonly SpanSuppression $inner)
    {
    }

    public function isSuppressed(ContextInterface $context): bool
    {
        return ExcludedRequest::isActive() || $this->inner->isSuppressed($context);
    }

    public function suppress(ContextInterface $context): ContextInterface
    {
        return $this->inner->suppress($context);
    }
}

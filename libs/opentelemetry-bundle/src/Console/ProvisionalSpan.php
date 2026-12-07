<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\ScopeInterface;

/**
 * @internal
 */
final class ProvisionalSpan
{
    /** whether the console tracer made the span the root of a command */
    public bool $isClaimed = false;
    /** whether the span has an error of its own: an exception that the application rendered, before any command */
    public bool $hasError = false;
    public bool $isFinished = false;

    public function __construct(
        public readonly SpanInterface $span,
        public readonly ScopeInterface $scope,
    ) {
    }

    public function drop(): void
    {
        DroppedTraces::add($this->span->getContext()->getTraceId());
    }
}

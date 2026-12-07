<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\Context\ScopeInterface;
use Symfony\Component\Console\Command\Command;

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
    public bool $isDropped = false;
    /** the command of a run that no console tracer took over, whose run() this span follows */
    public ?Command $bareCommand = null;
    /** the context without a span that is on top while that command runs */
    public ?ScopeInterface $quietScope = null;

    public function __construct(
        public readonly SpanInterface $span,
        public readonly ScopeInterface $scope,
    ) {
    }

    public function drop(): void
    {
        $this->isDropped = true;
        DroppedTraces::add($this->span->getContext()->getTraceId());
    }
}
